"""The run-time graph: happy path, transient retry, human approval for destructive actions, retry budget.
The LLM is replaced by Pydantic AI's FunctionModel so the tests are deterministic and free."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "orchestration"))
pytest.importorskip("langgraph")
pytest.importorskip("pydantic_ai")

from langgraph.types import Command  # noqa: E402
from pydantic_ai.messages import ModelResponse, ToolCallPart  # noqa: E402
from pydantic_ai.models.function import FunctionModel  # noqa: E402

from erp_lakehouse.contracts import RunRequest, StepResult, StepStatus  # noqa: E402
from pipeline_graph import build_graph  # noqa: E402


class FakeRunner:
    def __init__(self, fail_plan: dict):
        self.fail_plan = dict(fail_plan)   # stage -> number of times it fails before succeeding
        self.calls = []

    def run(self, stage, request):
        self.calls.append((stage, request.full_refresh))
        if self.fail_plan.get(stage, 0) > 0:
            self.fail_plan[stage] -= 1
            return [StepResult(layer="bronze" if stage == "bronze" else ("qc" if stage == "qc" else "dw"),
                               table_name=f"{stage}_job", status=StepStatus.failed, message="ConcurrentAppendException")]
        return [StepResult(layer="bronze" if stage == "bronze" else ("qc" if stage == "qc" else "dw"),
                           table_name=f"{stage}_job", status=StepStatus.success)]

    def run_log(self, table):
        return "ConcurrentAppendException: files were added by a concurrent update"


def model_deciding(action, tables=()):
    def fn(messages, info):
        tool = info.output_tools[0]
        return ModelResponse(parts=[ToolCallPart(tool.name, {"action": action, "tables": list(tables),
                                                             "root_cause": "test", "confidence": 0.9})])
    return FunctionModel(fn)


def run(graph, cfg, **kw):
    return graph.invoke({"request": RunRequest(tier="high")}, cfg, **kw)


def test_happy_path():
    r = FakeRunner({})
    out = run(build_graph(r, model_deciding("halt")), {"configurable": {"thread_id": "1"}})
    assert [c[0] for c in r.calls] == ["bronze", "silver", "dw", "qc"]
    assert out["report"].startswith("run SUCCEEDED")


def test_transient_failure_is_retried_by_triage():
    r = FakeRunner({"silver": 1})
    out = run(build_graph(r, model_deciding("retry")), {"configurable": {"thread_id": "2"}})
    assert [c[0] for c in r.calls] == ["bronze", "silver", "silver", "dw", "qc"]
    assert "SUCCEEDED after 1 retry" in out["report"]


def test_retry_budget_enforced_in_code():
    r = FakeRunner({"dw": 99})
    out = run(build_graph(r, model_deciding("retry")), {"configurable": {"thread_id": "3"}})
    assert [c[0] for c in r.calls].count("dw") == 3                   # 1 + MAX_RETRIES
    assert "retry budget exhausted" in out["report"]


def test_full_refresh_waits_for_human():
    r = FakeRunner({"bronze": 1})
    g = build_graph(r, model_deciding("full_refresh_table", ["journal_line"]))
    cfg = {"configurable": {"thread_id": "4"}}
    first = run(g, cfg)
    assert "__interrupt__" in first and first["__interrupt__"][0].value["tables"] == ["journal_line"]
    assert r.calls == [("bronze", False)]                             # nothing ran past the gate
    out = g.invoke(Command(resume=True), cfg)                         # a person approves
    assert r.calls[1] == ("bronze", True) and out["report"].startswith("run SUCCEEDED")
