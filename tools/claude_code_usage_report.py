"""Granular Claude Code token usage from the local session transcripts. No Databricks compute, no credits needed.

Claude Code writes each session to ~/.claude/projects/<project-folder>/<session-id>.jsonl, and every model
response line carries its token usage. This script reads them all and reports per session, per day, per model and
per project, separating subagent (sidechain) traffic from the main conversation.

    python tools/claude_code_usage_report.py                       # last 30 days, all projects
    python tools/claude_code_usage_report.py --days 7 --project erp
    python tools/claude_code_usage_report.py --rates rates.json --csv usage.csv

--rates (optional) prices tokens with YOUR rates, $ per million tokens, keyed by a substring of the model name:
    {"opus":   {"input": 0, "output": 0, "cache_write": 0, "cache_read": 0},
     "sonnet": {"input": 0, "output": 0, "cache_write": 0, "cache_read": 0}}
Fill in the numbers from your Databricks / Anthropic price list; without --rates the report shows tokens only.
Covers only sessions run on this machine.
"""
from __future__ import annotations

import argparse
import csv
import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

FIELDS = ("input", "output", "cache_write", "cache_read")


def read_usage(root: Path, since: datetime, project_filter: str | None):
    """Yield one record per model response. Streaming can write the same response on several lines, so lines are
    de-duplicated by (message id, request id) and the last one (final token counts) wins."""
    for f in root.glob("*/*.jsonl"):
        project = f.parent.name
        if project_filter and project_filter.lower() not in project.lower():
            continue
        seen: dict[tuple, dict] = {}
        with open(f, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                try:
                    d = json.loads(line)
                except json.JSONDecodeError:
                    continue
                m = d.get("message")
                if not isinstance(m, dict) or not isinstance(m.get("usage"), dict):
                    continue
                ts = d.get("timestamp")
                try:
                    t = datetime.fromisoformat(ts.replace("Z", "+00:00")) if ts else None
                except ValueError:
                    t = None
                if t is None or t < since:
                    continue
                u = m["usage"]
                seen[(m.get("id"), d.get("requestId"))] = {
                    "project": project, "session": d.get("sessionId") or f.stem, "time": t,
                    "model": m.get("model") or "unknown", "subagent": bool(d.get("isSidechain")),
                    "input": int(u.get("input_tokens") or 0), "output": int(u.get("output_tokens") or 0),
                    "cache_write": int(u.get("cache_creation_input_tokens") or 0),
                    "cache_read": int(u.get("cache_read_input_tokens") or 0)}
        yield from seen.values()


def price(rec: dict, rates: dict | None) -> float | None:
    if not rates:
        return None
    for key, r in rates.items():
        if key.lower() in rec["model"].lower():
            return sum(rec[k] * float(r.get(k, 0)) for k in FIELDS) / 1e6
    return None


def aggregate(recs, key, rates):
    out = defaultdict(lambda: {"requests": 0, **{k: 0 for k in FIELDS}, "usd": 0.0, "priced": True})
    for r in recs:
        a = out[key(r)]
        a["requests"] += 1
        for k in FIELDS:
            a[k] += r[k]
        p = price(r, rates)
        if p is None:
            a["priced"] = False
        else:
            a["usd"] += p
    return out


def fmt(n: int) -> str:
    return f"{n / 1e6:.2f}M" if n >= 1e6 else f"{n / 1e3:.1f}k" if n >= 1e3 else str(n)


def table(title, agg, rates, limit=None):
    rows = sorted(agg.items(), key=lambda kv: -(kv[1]["usd"] if rates else sum(kv[1][k] for k in FIELDS)))
    print(f"\n{title}")
    print(f"  {'key':58s} {'req':>6s} {'input':>8s} {'output':>8s} {'cache_w':>8s} {'cache_r':>9s}" +
          ("   est_usd" if rates else ""))
    for k, a in rows[:limit]:
        usd = (f"  {a['usd']:8.2f}" + ("" if a["priced"] else "*")) if rates else ""
        print(f"  {str(k)[:58]:58s} {a['requests']:6d} {fmt(a['input']):>8s} {fmt(a['output']):>8s} "
              f"{fmt(a['cache_write']):>8s} {fmt(a['cache_read']):>9s}{usd}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", default=str(Path.home() / ".claude" / "projects"))
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--project", help="substring of the project folder name")
    ap.add_argument("--rates", help="JSON file with your $/million-token rates per model")
    ap.add_argument("--csv", help="write one row per session to this CSV")
    a = ap.parse_args()
    rates = json.loads(Path(a.rates).read_text()) if a.rates else None
    since = datetime.now(timezone.utc) - timedelta(days=a.days)
    recs = list(read_usage(Path(a.root).expanduser(), since, a.project))
    if not recs:
        print(f"No Claude Code usage found under {a.root} in the last {a.days} days.")
        return
    tot = aggregate(recs, lambda r: "all", rates)["all"]
    print(f"{len(recs):,} model responses since {since:%Y-%m-%d}: input {fmt(tot['input'])}, output {fmt(tot['output'])}, "
          f"cache write {fmt(tot['cache_write'])}, cache read {fmt(tot['cache_read'])}"
          + (f", est ${tot['usd']:.2f}" if rates else ""))
    table("By day", aggregate(recs, lambda r: r["time"].strftime("%Y-%m-%d"), rates), rates)
    table("By model", aggregate(recs, lambda r: r["model"], rates), rates)
    table("Main conversation vs subagents", aggregate(recs, lambda r: "subagents" if r["subagent"] else "main", rates), rates)
    table("By project", aggregate(recs, lambda r: r["project"], rates), rates)
    sess = aggregate(recs, lambda r: (r["project"], r["session"]), rates)
    table("Top 15 sessions (project, session id)", sess, rates, limit=15)
    if rates and any(price(r, rates) is None for r in recs):
        print("\n  * = some responses used a model with no entry in --rates (not priced)")
    if a.csv:
        span = defaultdict(lambda: [None, None])
        for r in recs:
            s = span[(r["project"], r["session"])]
            s[0] = min(s[0] or r["time"], r["time"])
            s[1] = max(s[1] or r["time"], r["time"])
        with open(a.csv, "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["project", "session_id", "started_utc", "ended_utc", "requests", *FIELDS, "est_usd"])
            for (p, s), v in sorted(sess.items(), key=lambda kv: kv[1]["usd"] if rates else 0, reverse=True):
                w.writerow([p, s, span[(p, s)][0].isoformat(), span[(p, s)][1].isoformat(), v["requests"],
                            *[v[k] for k in FIELDS], round(v["usd"], 4) if rates else ""])
        print(f"\nper-session CSV written to {a.csv}")


if __name__ == "__main__":
    main()
