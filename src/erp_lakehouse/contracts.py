"""Typed contracts (Pydantic v2) for the whole pipeline.

Why Pydantic here: every input (the YAML registry, a run request from a job parameter or an agent) and every
output (step results, DQ results, the run report) is validated at the boundary. A typo in the registry fails
at load time with a precise message, not 40 minutes into a Spark job. The same models are the typed
inputs/outputs of the LangGraph nodes and the Pydantic AI triage agent (orchestration/), so humans, jobs and
agents all speak one schema.
"""
from __future__ import annotations

import re
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

SPARK_TYPE = re.compile(r"^(STRING|INT|BIGINT|BOOLEAN|DATE|TIMESTAMP|DOUBLE|DECIMAL\(\d+,\d+\))$")


class Tier(str, Enum):
    high = "high"          # high volume and/or high velocity: every 15 min, incremental, parallel JDBC
    moderate = "moderate"  # hourly, incremental watermark
    low = "low"            # daily, full snapshot with hash-diff


class LoadMode(str, Enum):
    full_snapshot = "full_snapshot"
    incremental_watermark = "incremental_watermark"
    append_only = "append_only"
    cdc_files = "cdc_files"


class JdbcPartitioning(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["range", "predicates"]
    column: str | None = None            # range mode: numeric key
    date_column: str | None = None       # predicates mode: date column
    months_per_slice: int = 3

    @model_validator(mode="after")
    def _check(self):
        if self.mode == "range" and not self.column:
            raise ValueError("range partitioning needs `column`")
        if self.mode == "predicates" and not self.date_column:
            raise ValueError("predicates partitioning needs `date_column`")
        return self


class TableSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = ""                       # filled from the YAML key
    tier: Tier
    load_mode: LoadMode
    pk: list[str] = Field(min_length=1)
    columns: list[tuple[str, str]]       # parsed from "col TYPE, col TYPE"
    watermark_column: str | None = None
    jdbc_partitioning: JdbcPartitioning | None = None
    cluster_by: list[str] | None = None
    data_products: list[str] = Field(min_length=1)
    scd: Literal[1, 2] | None = None     # master data: how the DW dimension keeps history
    lookback_minutes: int | None = None  # overrides defaults.lookback_minutes

    @field_validator("columns", mode="before")
    @classmethod
    def _parse_columns(cls, v):
        if isinstance(v, str):
            out = []
            # split on commas that are not inside DECIMAL(p,s)
            for part in re.split(r",\s*(?![^()]*\))", v.strip()):
                name, typ = part.strip().split(None, 1)
                out.append((name.lower(), typ.strip().upper()))
            return out
        return v

    @field_validator("columns")
    @classmethod
    def _types_known(cls, v):
        bad = [f"{c} {t}" for c, t in v if not SPARK_TYPE.match(t)]
        if bad:
            raise ValueError(f"unsupported column types: {bad}")
        names = [c for c, _ in v]
        if len(names) != len(set(names)):
            raise ValueError("duplicate column names")
        return v

    @model_validator(mode="after")
    def _consistency(self):
        cols = {c for c, _ in self.columns}
        missing = [k for k in self.pk if k not in cols]
        if missing:
            raise ValueError(f"{self.name}: pk {missing} not in columns")
        if self.load_mode in (LoadMode.incremental_watermark, LoadMode.append_only):
            if not self.watermark_column:
                raise ValueError(f"{self.name}: {self.load_mode.value} needs watermark_column")
        if self.watermark_column and self.watermark_column not in cols:
            raise ValueError(f"{self.name}: watermark_column {self.watermark_column} not in columns")
        for c in self.cluster_by or []:
            if c not in cols:
                raise ValueError(f"{self.name}: cluster_by {c} not in columns")
        jp = self.jdbc_partitioning
        if jp and (jp.column or jp.date_column) not in cols:
            raise ValueError(f"{self.name}: jdbc partition column not in columns")
        return self

    @property
    def column_names(self) -> list[str]:
        return [c for c, _ in self.columns]

    @property
    def non_pk(self) -> list[str]:
        return [c for c, _ in self.columns if c not in self.pk]


class TierConf(BaseModel):
    schedule: str
    max_parallel_tables: int = Field(ge=1, le=32)
    jdbc_partitions: int = Field(ge=1, le=64)
    compute: str


class DataProduct(BaseModel):
    description: str
    owner: str


class Defaults(BaseModel):
    lookback_minutes: int = Field(ge=0, default=120)
    max_delete_pct: float = Field(gt=0, le=1, default=0.10)
    delete_reconcile: Literal["daily", "weekly", "never"] = "weekly"


class SourceRegistry(BaseModel):
    model_config = ConfigDict(extra="forbid")
    defaults: Defaults
    tiers: dict[Tier, TierConf]
    data_products: dict[str, DataProduct]
    tables: dict[str, TableSpec]

    @model_validator(mode="after")
    def _refs(self):
        for name, t in self.tables.items():
            t.name = name
            unknown = [p for p in t.data_products if p not in self.data_products]
            if unknown:
                raise ValueError(f"{name}: unknown data_products {unknown}")
        return self

    def by_tier(self, tier: Tier | str) -> dict[str, TableSpec]:
        tier = Tier(tier)
        return {n: t for n, t in self.tables.items() if t.tier == tier}

    def lookback(self, t: TableSpec) -> int:
        return self.defaults.lookback_minutes if t.lookback_minutes is None else t.lookback_minutes


def load_registry(path: str | Path) -> SourceRegistry:
    """Read and validate conf/source_registry.yaml. Raises pydantic.ValidationError with exact paths."""
    raw = yaml.safe_load(Path(path).read_text())
    for name, spec in raw.get("tables", {}).items():
        spec.setdefault("name", name)
    return SourceRegistry.model_validate(raw)


# ---------------------------------------------------------------- run-time inputs and outputs

class RunRequest(BaseModel):
    """What a job (job parameters), a person or an agent asks the pipeline to do."""
    model_config = ConfigDict(extra="forbid")
    tier: Tier | None = None                    # None = all tiers
    tables: list[str] | None = None             # None = every table of the tier
    full_refresh: bool = False                  # ignore watermarks (backfill)
    dry_run: bool = False                       # plan only: what would be read, nothing written
    requested_by: str = "scheduler"


class Watermark(BaseModel):
    table_name: str
    column: str
    value: str | None                           # stored as text: works for timestamps, dates and ids
    batch_id: str                               # deterministic id of the batch that set it
    updated_at: datetime


class StepStatus(str, Enum):
    success = "SUCCESS"
    failed = "FAILED"
    skipped = "SKIPPED"


class StepResult(BaseModel):
    layer: Literal["bronze", "dq", "silver", "dw", "qc", "publish", "pipeline"]
    table_name: str
    status: StepStatus
    rows_read: int | None = None
    rows_inserted: int | None = None
    rows_updated: int | None = None
    rows_deleted: int | None = None
    watermark_from: str | None = None
    watermark_to: str | None = None
    seconds: float | None = None
    message: str | None = None


class DQCheckResult(BaseModel):
    check: str
    table_name: str
    severity: Literal["error", "warn"]
    failed_rows: int
    passed: bool
    sample: list[dict] = Field(default_factory=list)   # up to 5 offending keys, for triage


class RunReport(BaseModel):
    run_id: str
    request: RunRequest
    steps: list[StepResult] = Field(default_factory=list)
    dq: list[DQCheckResult] = Field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(s.status != StepStatus.failed for s in self.steps) and all(
            d.passed or d.severity == "warn" for d in self.dq)
