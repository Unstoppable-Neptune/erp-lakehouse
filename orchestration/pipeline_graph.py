"""Agentic RUN-TIME orchestration: LangGraph state machine + a Pydantic AI triage agent.

Division of labour (the important design decision):
  * Deterministic work stays deterministic. Bronze/silver/DW/QC are Databricks Jobs (or local functions in
    tests). The graph calls them; no LLM decides how to MERGE or what a watermark is.
  * The LLM is used where judgment helps: reading a failure (run log, DQ result, error text) and choosing
    ONE action from a closed set (Pydantic `TriageDecision`). It cannot run SQL or touch data.
  * Guardrails are in the graph, not in the prompt: max retries, and any destructive action (full refresh of
    a table) stops at a LangGraph `interrupt()` until a human approves.

    plan -> bronze -> silver -> dw -> qc -> report
              \\________\\______\\_____\\-- on failure --> triage --(retry)--> back to the failed stage
                                                           --(full_refresh)--> approve (human) --> bronze
                                                           --(halt)--> report

Models: Pydantic AI is model-agnostic. On AWS use Claude on Amazon Bedrock ("bedrock:<model id>") so traffic,
IAM and logging stay in your account; deploy this graph on AgentCore Runtime for a managed, isolated runtime.
"""
from __future__ import annotations

import sys
from pathlib import Path
from typing import Literal, Protocol

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from pydantic import BaseModel, Field
from pydantic_ai import Agent, RunContext

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from erp_lakehouse.contracts import RunRequest, StepResult, StepStatus  # noqa: E402

Stage = Literal["bronze", "silver", "dw", "qc"]
MAX_RETRIES = 2


# ---------------------------------------------------------------- typed I/O

class TriageDecision(BaseModel):
    """The ONLY thing the LLM may return. Anything else fails validation and Pydantic AI asks it again."""
    action: Literal["retry", "full_refresh_table", "halt"]
    tables: list[str] = Field(default_factory=list, description="tables the action applies to")
    root_cause: str = Field(description="one sentence, grounded in the evidence given")
    confidence: float = Field(ge=0, le=1)


class PipelineState(BaseModel):
    request: RunRequest
    stage: Stage = "bronze"
    results: list[StepResult] = Field(default_factory=list)
    failed_stage: Stage | None = None
    retries: int = 0
    triage: TriageDecision | None = None
    approved: bool | None = None
    report: str | None = None


class Runner(Protocol):
    """Runs one stage and returns its StepResults. Prod: DatabricksJobsRunner; tests: a fake."""
    def run(self, stage: Stage, request: RunRequest) -> list[StepResult]: ...
    def run_log(self, table: str) -> str: ...


class DatabricksJobsRunner:
    """Triggers the bundle's jobs (databricks.yml) with job parameters and waits for the result."""
    JOBS = {"bronze": "erp_bronze_{tier}", "silver": "erp_silver_dw", "dw": "erp_silver_dw", "qc": "erp_qc"}

    def __init__(self):
        from databricks.sdk import WorkspaceClient
        self.w = WorkspaceClient()

    def _job_id(self, name: str) -> int:
        return next(j.job_id for j in self.w.jobs.list(name=name))

    def run(self, stage, request):
        name = self.JOBS[stage].format(tier=(request.tier.value if request.tier else "high"))
        params = {"tier": request.tier.value if request.tier else "high",
                  "full_refresh": str(request.full_refresh).lower()}
        run = self.w.jobs.run_now_and_wait(job_id=self._job_id(name), job_parameters=params)
        ok = run.state.result_state.value == "SUCCESS"
        return [StepResult(layer=stage if stage != "qc" else "qc", table_name=name,
                           status=StepStatus.success if ok else StepStatus.failed,
                           message=run.state.state_message)]

    def run_log(self, table):
        """Last 5 audit rows for the table via the SQL Statement API (warehouse id from env)."""
        import os
        r = self.w.statement_execution.execute_statement(
            warehouse_id=os.environ["DATABRICKS_WAREHOUSE_ID"], wait_timeout="30s",
            statement="SELECT layer, status, rows_read, watermark, left(message, 1500) AS message "
                      "FROM `erp-demo`.erp_ops.etl_run_log WHERE table_name = :t ORDER BY started_at DESC LIMIT 5",
            parameters=[{"name": "t", "value": table}])          # parameterized: table name never concatenated
        return str(r.result.data_array if r.result else r.status)


# ---------------------------------------------------------------- triage agent (Pydantic AI)

class TriageDeps(BaseModel):
    model_config = {"arbitrary_types_allowed": True}
    runner: object
    failures: list[StepResult]


triage_agent = Agent(
    None,   # model chosen at run time, e.g. "bedrock:<claude model id>" or a TestModel in tests
    deps_type=TriageDeps,
    output_type=TriageDecision,
    instructions=(
        "You triage failed steps of an ERP data pipeline (bronze/silver/DW on Databricks Delta). "
        "Use the tools to read the evidence. Choose `retry` for transient errors (throttling, timeouts, "
        "concurrent-commit conflicts, cluster start failures). Choose `full_refresh_table` only when the "
        "evidence shows watermark corruption or a source rewrite that incremental loads cannot follow; name "
        "the tables. Choose `halt` for data-quality failures, schema changes and anything you cannot explain. "
        "Never guess: if the evidence is thin, halt with low confidence."),
)


@triage_agent.tool
def failed_steps(ctx: RunContext[TriageDeps]) -> list[dict]:
    """The failed StepResults of this run (table, layer, message)."""
    return [f.model_dump(include={"layer", "table_name", "message"}) for f in ctx.deps.failures]


@triage_agent.tool
def recent_run_log(ctx: RunContext[TriageDeps], table: str) -> str:
    """Recent etl_run_log rows for one table, including watermarks and error stack traces."""
    return ctx.deps.runner.run_log(table)


# ---------------------------------------------------------------- graph

def build_graph(runner: Runner, model, checkpointer=None):
    def run_stage(stage: Stage):
        def node(state: PipelineState) -> Command:
            res = runner.run(stage, state.request)
            nxt = {"bronze": "silver", "silver": "dw", "dw": "qc", "qc": "report"}[stage]
            failed = [r for r in res if r.status == StepStatus.failed]
            update = {"results": state.results + res, "stage": stage}
            if failed:
                return Command(goto="triage", update={**update, "failed_stage": stage})
            return Command(goto=nxt, update={**update, "failed_stage": None})
        return node

    def triage(state: PipelineState) -> Command:
        failures = [r for r in state.results if r.status == StepStatus.failed][-10:]
        if state.retries >= MAX_RETRIES:      # guardrail in code, not in the prompt
            d = TriageDecision(action="halt", root_cause="retry budget exhausted", confidence=1.0)
        else:
            d = triage_agent.run_sync("Triage these failures.", model=model,
                                      deps=TriageDeps(runner=runner, failures=failures)).output
        if d.action == "retry":
            return Command(goto=state.failed_stage, update={"triage": d, "retries": state.retries + 1})
        if d.action == "full_refresh_table":
            return Command(goto="approve", update={"triage": d})
        return Command(goto="report", update={"triage": d})

    def approve(state: PipelineState) -> Command:
        # Destructive: pause the graph; a person resumes it with Command(resume=True/False)
        ok = interrupt({"question": "Approve full refresh?", "tables": state.triage.tables,
                        "root_cause": state.triage.root_cause})
        if ok:
            req = state.request.model_copy(update={"full_refresh": True, "tables": state.triage.tables})
            return Command(goto="bronze", update={"approved": True, "request": req, "retries": state.retries + 1})
        return Command(goto="report", update={"approved": False})

    def report(state: PipelineState) -> dict:
        failed = [r for r in state.results if r.status == StepStatus.failed]
        last = {}
        for r in state.results:
            last[(r.layer, r.table_name)] = r
        ok = all(r.status != StepStatus.failed for r in last.values())
        lines = [f"run {'SUCCEEDED' if ok else 'FAILED'} after {state.retries} retr{'y' if state.retries == 1 else 'ies'}"]
        if state.triage:
            lines.append(f"triage: {state.triage.action} ({state.triage.root_cause})")
        lines += [f"- {r.layer}/{r.table_name}: {r.message}" for r in failed]
        return {"report": "\n".join(lines)}

    g = StateGraph(PipelineState)
    g.add_node("plan", lambda s: {"stage": "bronze"})
    for st in ("bronze", "silver", "dw", "qc"):
        g.add_node(st, run_stage(st))
    g.add_node("triage", triage)
    g.add_node("approve", approve)
    g.add_node("report", report)
    g.add_edge(START, "plan")
    g.add_edge("plan", "bronze")
    g.add_edge("report", END)
    return g.compile(checkpointer=checkpointer or InMemorySaver())
