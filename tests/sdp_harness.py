"""Local executor for the Lakeflow Spark Declarative Pipeline files (tests only).

Databricks runs pipelines/transformations/** with its own engine. Open-source PySpark has no AUTO CDC or
expectations, and Delta jars are not available in this sandbox, so this harness gives the pipeline files a fake
`pyspark.pipelines` module that RECORDS every dataset and flow, then executes the graph on local Spark with the
documented semantics, small-data style:

  materialized view        recomputed from its query on every update
  @dp.table (streaming)    appends only the source rows not read before (per-reader offsets)
  @dp.table replace_where  deletes the predicate's rows from the table, inserts the query's rows matching it
  AUTO CDC (SCD1 / SCD2)   per key, events applied in sequence_by order; deletes; __START_AT / __END_AT
  AUTO CDC FROM SNAPSHOT   diff of each snapshot against the target (SCD1 / SCD2 with snapshot versions)
  expectations             warn (counted), drop (filtered), fail (raises ExpectationFailed)

SourceSim stands in for the ERP source: Delta tables with a change data feed (versions, insert / update
pre+postimage / delete events). It is a test double, not a re-implementation of Databricks: what it proves is
that the declarative code is wired right and that its business results match the imperative DW.
"""
from __future__ import annotations

import re
import sys
import types
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, Row
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parents[1]
PIPELINES = ROOT / "pipelines" / "transformations"


def norm(name: str) -> str:
    return name.replace("`", "").lower()


class ExpectationFailed(Exception):
    pass


# ======================================================================= fake `pyspark.pipelines`

class Graph:
    def __init__(self):
        self.datasets: dict[str, dict] = {}
        self.flows: list[dict] = []

    def add(self, kind, name, fn=None, **kw):
        name = norm(name)
        assert name not in self.datasets, f"dataset defined twice: {name}"
        self.datasets[name] = {"kind": kind, "fn": fn, "kw": kw, "exp": list(getattr(fn, "_exp", []))}


def make_dp(graph: Graph) -> types.ModuleType:
    dp = types.ModuleType("pyspark.pipelines")

    def _dataset(kind):
        def deco_factory(name=None, **kw):
            def deco(fn):
                graph.add(kind, name or fn.__name__, fn, **kw)
                return fn
            return deco
        return deco_factory

    dp.materialized_view = _dataset("mv")
    dp.table = _dataset("table")
    dp.temporary_view = _dataset("view")

    def _expect(kind, many=False):
        def factory(*args):
            pairs = list(args[0].items()) if many else [(args[0], args[1])]

            def deco(fn):
                fn._exp = [(kind, n, c) for n, c in pairs] + list(getattr(fn, "_exp", []))
                return fn
            return deco
        return factory

    dp.expect, dp.expect_or_drop, dp.expect_or_fail = _expect("warn"), _expect("drop"), _expect("fail")
    dp.expect_all, dp.expect_all_or_drop, dp.expect_all_or_fail = (_expect("warn", True), _expect("drop", True),
                                                                   _expect("fail", True))
    dp.create_streaming_table = lambda name, **kw: graph.add("st", name, **kw)
    dp.create_auto_cdc_flow = lambda **kw: graph.flows.append({"type": "auto_cdc", **kw})
    dp.create_auto_cdc_from_snapshot_flow = lambda **kw: graph.flows.append({"type": "snapshot", **kw})
    return dp


# ======================================================================= source double (Delta + change feed)

class SourceSim:
    """ERP source tables keyed by name, each a list of rows plus a change log of committed versions."""

    def __init__(self, spark, schema_prefix="erp-demo.erp_src"):
        self.spark, self.prefix = spark, schema_prefix
        self.tables: dict[str, dict] = {}
        self.clock = datetime(2026, 1, 1)

    def fq(self, t):
        return norm(f"{self.prefix}.{t}")

    def _commit(self, t, events):
        tb = self.tables[t]
        tb["version"] += 1
        self.clock += timedelta(hours=1)
        tb["log"] += [(tb["version"], self.clock, kind, row) for kind, row in events]

    def load(self, t: str, df: DataFrame, rows: list[dict], key: list[str]):
        self.tables[t] = {"schema": df.schema, "rows": [dict(r) for r in rows], "key": key, "version": 0, "log": []}
        self._commit(t, [("insert", dict(r)) for r in rows])

    def _match(self, t, pred):
        return [r for r in self.tables[t]["rows"] if pred(r)]

    def update(self, t, pred, **changes):
        ev = []
        for r in self._match(t, pred):
            ev.append(("update_preimage", dict(r)))
            r.update(changes)
            ev.append(("update_postimage", dict(r)))
        self._commit(t, ev)

    def delete(self, t, pred):
        gone = self._match(t, pred)
        self.tables[t]["rows"] = [r for r in self.tables[t]["rows"] if not pred(r)]
        self._commit(t, [("delete", dict(r)) for r in gone])

    def insert(self, t, rows):
        self.tables[t]["rows"] += [dict(r) for r in rows]
        self._commit(t, [("insert", dict(r)) for r in rows])

    def overwrite(self, t):
        """INSERT OVERWRITE with identical data: CDF shows delete + insert of every row in ONE version."""
        rows = self.tables[t]["rows"]
        self._commit(t, [("delete", dict(r)) for r in rows] + [("insert", dict(r)) for r in rows])

    def truncate(self, t):
        self.delete(t, lambda r: True)

    # reads
    def snapshot(self, t) -> DataFrame:
        tb = self.tables[t]
        return self.spark.createDataFrame([Row(**r) for r in tb["rows"]] or [], tb["schema"])

    def changes(self, t, after_version: int) -> tuple[DataFrame, int]:
        tb = self.tables[t]
        schema = T.StructType(list(tb["schema"].fields) + [
            T.StructField("_change_type", T.StringType()), T.StructField("_commit_version", T.LongType()),
            T.StructField("_commit_timestamp", T.TimestampType())])
        rows = [{**r, "_change_type": k, "_commit_version": v, "_commit_timestamp": ts}
                for v, ts, k, r in tb["log"] if v > after_version]
        return self.spark.createDataFrame([Row(**r) for r in rows] or [], schema), tb["version"]

    def appended(self, t, after_version: int) -> tuple[DataFrame, int]:
        df, v = self.changes(t, after_version)
        return df.where("_change_type = 'insert'").drop("_change_type", "_commit_version", "_commit_timestamp"), v


# ======================================================================= the spark proxy pipeline code sees

class _StreamReader:
    def __init__(self, h):
        self.h, self.opts = h, {}

    def option(self, k, v):
        self.opts[k.lower()] = str(v).lower()
        return self

    def format(self, f):
        raise NotImplementedError("Auto Loader is not emulated (no cdc_files tables in the registry)")

    def table(self, name):
        return self.h.stream_read(norm(name), self.opts.get("readchangefeed") == "true")


class _Reader:
    def __init__(self, h):
        self.h = h

    def table(self, name):
        return self.h.read(norm(name))

    def __getattr__(self, a):
        return getattr(self.h.spark.read, a)


class _Conf:
    def __init__(self, conf):
        self.conf = conf

    def get(self, k, default=None):
        return self.conf.get(k, default)


class SparkProxy:
    def __init__(self, h):
        self._h = h
        self.conf = _Conf(h.conf)
        self.read = _Reader(h)

    @property
    def readStream(self):
        return _StreamReader(self._h)

    def sql(self, q):
        def sub(m):
            name = norm(m.group(0))
            view = name.replace(".", "__")
            self._h.read(name).createOrReplaceTempView(view)
            return view
        return self._h.spark.sql(re.sub(r"\berp_(?:bronze|silver|dw|mart)\.\w+", sub, q))

    def __getattr__(self, a):
        return getattr(self._h.spark, a)


# ======================================================================= pipeline executor

class Pipeline:
    """One pipeline = a set of source files + settings. `update()` = one triggered pipeline update."""

    def __init__(self, spark, catalog: dict, files: list[Path], conf: dict, source: SourceSim):
        self.spark, self.catalog, self.files, self.conf, self.src = spark, catalog, files, conf, source
        self.offsets: dict[tuple[str, str], int] = {}         # (reader, source) -> last version read
        self.snapshot_versions: dict[str, int] = {}           # snapshot flow target -> last applied version
        self.cdc_seq: dict[str, dict] = {}                     # auto cdc target -> key -> last sequence
        self.metrics: dict[tuple[str, str], int] = {}          # (dataset, expectation) -> violating rows (warn)
        self.st_log: dict[str, dict] = {}                      # change feed of SCD1 streaming tables we write
        self.graph: Graph | None = None
        self.owned: set[str] = set()

    # ---- graph
    def load_graph(self):
        self.graph = Graph()
        dp = make_dp(self.graph)
        import pyspark
        sys.modules["pyspark.pipelines"] = dp
        pyspark.pipelines = dp
        proxy = SparkProxy(self)
        for f in self.files:
            code = compile(f.read_text(), str(f), "exec")
            exec(code, {"spark": proxy, "dbutils": None, "__name__": f"sdp_{f.stem}"})
        self.owned = set(self.graph.datasets)

    # ---- reads
    def read(self, name):
        if name in self._memo:
            return self._memo[name]
        if name in self._building:                 # a flow reading its own target sees the last committed state
            prev = self.catalog.get(name)
            return prev if prev is not None else self.spark.createDataFrame([], "x INT")
        if self.graph and name in self.graph.datasets:
            return self.materialize(name)
        if name in self.catalog:
            return self.catalog[name]
        t = name.split(".")[-1]
        if name == self.src.fq(t):
            return self.src.snapshot(t)
        raise KeyError(f"table not found: {name}")

    def stream_read(self, name, cdf: bool):
        key = (self._current, name)
        after = self.offsets.get(key, 0)
        if self.graph and name in self.graph.datasets:       # change feed of a table this pipeline writes
            assert cdf, "only change-feed reads of pipeline tables are emulated"
            state = self.read(name)
            log = self.st_log.get(name, {"version": 0, "events": []})
            schema = T.StructType(list(state.schema.fields) + [
                T.StructField("_change_type", T.StringType()), T.StructField("_commit_version", T.LongType()),
                T.StructField("_commit_timestamp", T.TimestampType())])
            rows = [{**r, "_change_type": k, "_commit_version": v, "_commit_timestamp": ts}
                    for v, ts, k, r in log["events"] if v > after]
            self._pending_offsets[key] = log["version"]
            return self.spark.createDataFrame([Row(**r) for r in rows] or [], schema)
        t = name.split(".")[-1]
        assert name == self.src.fq(t), f"streaming read of {name} not emulated"
        df, v = (self.src.changes if cdf else self.src.appended)(t, after)
        self._pending_offsets[key] = v
        return df

    def _log_changes(self, target, keys, old, new):
        """Delta change feed of a pipeline-written SCD1 table: diff by key between two committed states."""
        before = {tuple(r[k] for k in keys): r.asDict() for r in old.collect()} if old is not None else {}
        after = {tuple(r[k] for k in keys): r.asDict() for r in new.collect()}
        ev = [("delete", r) for k, r in before.items() if k not in after]
        for k, r in after.items():
            if k not in before:
                ev.append(("insert", r))
            elif before[k] != r:
                ev += [("update_preimage", before[k]), ("update_postimage", r)]
        log = self.st_log.setdefault(target, {"version": 0, "events": []})
        if ev:
            log["version"] += 1
            ts = self.src.clock + timedelta(minutes=30)          # the pipeline commits after the source
            log["events"] += [(log["version"], ts, k, r) for k, r in ev]

    # ---- execution
    def update(self):
        self.load_graph()
        self._memo, self._pending_offsets, self._current, self._building = {}, {}, None, set()
        for name in self.graph.datasets:
            self.read(name)
        self.offsets.update(self._pending_offsets)     # commit offsets only after the whole update succeeded
        return {n: self.catalog[n] for n in self.owned if n in self.catalog}

    def _expect(self, name, df, exps):
        for kind, ename, cond in exps:
            ok = F.coalesce(F.expr(cond), F.lit(False))
            if kind == "drop":
                df = df.where(ok)
            else:
                bad = df.where(~ok).count()
                if kind == "fail" and bad:
                    raise ExpectationFailed(f"{name}: {ename} failed on {bad} row(s)")
                if kind == "warn":
                    self.metrics[(name, ename)] = bad
        return df

    def _run_fn(self, name, d):
        prev, self._current = self._current, name
        try:
            return self._expect(name, d["fn"](), d["exp"])
        finally:
            self._current = prev

    def materialize(self, name):
        d = self.graph.datasets[name]
        if d["kind"] == "view":
            out = self._run_fn(name, d).localCheckpoint()
            self._memo[name] = out
            return out
        if d["kind"] == "mv":
            out = self._run_fn(name, d)
        elif d["kind"] == "table":
            new = self._run_fn(name, d)
            old = self.catalog.get(name)
            rw = d["kw"].get("replace_where")
            if rw is not None:
                keep = None if old is None else old.where(~F.coalesce(F.expr(rw), F.lit(False)))
                new = new.where(F.expr(rw))
                out = new if keep is None else keep.unionByName(new)
            else:
                out = new if old is None else old.unionByName(new)
        else:
            self._building.add(name)
            try:
                out = self._run_flows(name)
            finally:
                self._building.discard(name)
        out = out.localCheckpoint()
        self.catalog[name] = self._memo[name] = out
        return out

    # ---- flows
    def _run_flows(self, target):
        flows = [f for f in self.graph.flows if norm(f["target"]) == target]
        assert flows, f"streaming table without a flow: {target}"
        old = state = self.catalog.get(target)
        for fl in flows:
            state = (self._snapshot_flow if fl["type"] == "snapshot" else self._cdc_flow)(target, fl, state)
        if all(fl.get("stored_as_scd_type", 1) == 1 for fl in flows):
            state = state.localCheckpoint()
            self._log_changes(target, flows[0]["keys"], old, state)
        return state

    def _snapshot_flow(self, target, fl, state):
        src = fl["source"]
        assert callable(src), "table-name snapshot sources are not used by these pipelines"
        latest = self.snapshot_versions.get(target)
        while (res := src(latest)) is not None:
            df, version = res
            state = self._apply_snapshot(df, version, fl, state)
            latest = self.snapshot_versions[target] = version
        return state if state is not None else self.spark.createDataFrame([], "x INT")

    def _apply_snapshot(self, df, version, fl, state):
        keys, scd = fl["keys"], fl.get("stored_as_scd_type", 1)
        if scd == 1:
            return df
        tracked = fl.get("track_history_column_list") or [c for c in df.columns if c not in keys]
        snap = {tuple(r[k] for k in keys): r.asDict() for r in df.collect()}
        hist = [r.asDict() for r in state.collect()] if state is not None else []
        current = {tuple(r[k] for k in keys): r for r in hist if r["__END_AT"] is None}
        for k, r in current.items():
            new = snap.get(k)
            if new is None or any(new[c] != r[c] for c in tracked):
                r["__END_AT"] = version
            elif new != {c: r[c] for c in new}:
                r.update(new)                                   # untracked change: in place
        for k, new in snap.items():
            cur = current.get(k)
            if cur is None or cur["__END_AT"] == version:
                hist.append({**new, "__START_AT": version, "__END_AT": None})
        schema = T.StructType(list(df.schema.fields) + [T.StructField("__START_AT", T.LongType()),
                                                       T.StructField("__END_AT", T.LongType())])
        return self.spark.createDataFrame([Row(**r) for r in hist] or [], schema)

    def _cdc_flow(self, target, fl, state):
        src = self.read(norm(fl["source"]))
        keys, seq_col, scd = fl["keys"], fl["sequence_by"], fl.get("stored_as_scd_type", 1)
        dl = fl.get("apply_as_deletes")
        is_del = F.lit(False) if dl is None else F.coalesce(F.expr(dl) if isinstance(dl, str) else dl, F.lit(False))
        if fl.get("column_list"):
            data_cols = list(fl["column_list"])
        else:
            data_cols = [c for c in src.columns if c not in (fl.get("except_column_list") or [])]
        ev = src.select(*data_cols, F.col(seq_col).alias("__seq"), is_del.alias("__del")).collect()
        ev = sorted(ev, key=lambda r: r["__seq"])
        seq_type = src.schema[seq_col].dataType
        data_schema = T.StructType([src.schema[c] for c in data_cols])
        last = self.cdc_seq.setdefault(target, {})            # per-key high-water mark of applied sequences
        if scd == 1:
            rows = {tuple(r[k] for k in keys): r.asDict() for r in state.collect()} if state is not None else {}
            for e in ev:
                k = tuple(e[c] for c in keys)
                if k in last and e["__seq"] <= last[k]:
                    continue                                       # out-of-order / replayed event
                last[k] = e["__seq"]
                if e["__del"]:
                    rows.pop(k, None)
                else:
                    rows[k] = {c: e[c] for c in data_cols}
            return self.spark.createDataFrame([Row(**r) for r in rows.values()] or [], data_schema)
        tracked = fl.get("track_history_column_list") or [c for c in data_cols if c not in keys]
        hist = [r.asDict() for r in state.collect()] if state is not None else []
        for e in ev:
            k = tuple(e[c] for c in keys)
            if k in last and e["__seq"] <= last[k]:
                continue
            last[k] = e["__seq"]
            cur = next((h for h in hist if tuple(h[c] for c in keys) == k and h["__END_AT"] is None), None)
            if e["__del"]:
                if cur is not None:
                    cur["__END_AT"] = e["__seq"]
                continue
            new = {c: e[c] for c in data_cols}
            if cur is None:
                hist.append({**new, "__START_AT": e["__seq"], "__END_AT": None})
            elif any(new[c] != cur[c] for c in tracked):
                cur["__END_AT"] = e["__seq"]
                hist.append({**new, "__START_AT": e["__seq"], "__END_AT": None})
            else:
                cur.update(new)
        schema = T.StructType(list(data_schema.fields) + [T.StructField("__START_AT", seq_type),
                                                          T.StructField("__END_AT", seq_type)])
        return self.spark.createDataFrame([Row(**r) for r in hist] or [], schema)


def files(*subdirs: str) -> list[Path]:
    return sorted(p for s in subdirs for p in (PIPELINES / s).glob("*.py"))
