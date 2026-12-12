"""Tests for the stage selection and scheduling of scripts/repro.py"""

import sys
import threading
from pathlib import Path

import networkx as nx
import pytest

sys.path.insert(0, str(Path(__file__).parent))
from repro import (
    Result,
    Status,
    chain_lengths,
    changed,
    check_environment,
    dependencies,
    run_dag,
    select_stages,
    with_downstream,
    with_uncached_upstream,
)


def pipeline() -> nx.DiGraph:
    """Return a small pipeline, edges point from a stage to the stages it depends on.

    frozen <- a <- b <- merge <- final
         rwzi <- c <-/
    unrelated
    """
    graph = nx.DiGraph()
    graph.add_edges_from(
        [
            ("a", "frozen"),
            ("b", "a"),
            ("c", "rwzi"),
            ("merge", "b"),
            ("merge", "c"),
            ("final", "merge"),
        ]
    )
    graph.add_node("unrelated")
    return graph


def runnable(stage: str) -> bool:
    return stage != "frozen"


def test_select_stages():
    graph = pipeline()
    assert select_stages(graph, ["merge"], runnable) == {"a", "b", "c", "rwzi", "merge"}
    assert select_stages(graph, ["b", "c"], runnable) == {"a", "b", "c", "rwzi"}
    with pytest.raises(AssertionError, match="Unknown target"):
        select_stages(graph, ["missing"], runnable)
    with pytest.raises(AssertionError, match="cannot be run"):
        select_stages(graph, ["frozen"], runnable)


def test_with_downstream():
    graph = pipeline()
    selected = select_stages(graph, ["merge"], runnable)
    assert with_downstream(graph, selected, ["a"]) == {"a", "b", "merge"}
    assert with_downstream(graph, selected, ["merge"]) == {"merge"}
    assert with_downstream(graph, selected, []) == set()


def test_with_uncached_upstream():
    graph = pipeline()
    candidates = select_stages(graph, ["final"], runnable)
    assert with_uncached_upstream(graph, {"final"}, candidates, lambda stage: False) == {"final"}
    # merge needs b, which needs a: both are run if their uncached outputs are missing
    assert with_uncached_upstream(graph, {"merge"}, candidates, lambda stage: stage == "b") == {"merge", "b"}
    assert with_uncached_upstream(graph, {"merge"}, candidates, lambda stage: stage in "ab") == {"merge", "a", "b"}
    # The output of b is there, so the missing output of a is not needed
    assert with_uncached_upstream(graph, {"merge"}, candidates, lambda stage: stage == "a") == {"merge"}
    # Stages that cannot run are not added
    assert with_uncached_upstream(graph, {"a"}, candidates, lambda stage: True) == {"a"}


def test_dependencies_through_unselected_stage():
    graph = pipeline()
    # b is not selected, but merge still has to wait for a
    assert dependencies(graph, {"a", "merge"}) == {"a": set(), "merge": {"a"}}


def test_chain_lengths():
    graph = pipeline()
    selected = select_stages(graph, ["final"], runnable)
    # Indirect dependencies, such as final on a, do not make a chain longer
    assert chain_lengths(dependencies(graph, selected)) == {"a": 4, "rwzi": 4, "b": 3, "c": 3, "merge": 2, "final": 1}


def test_run_dag_starts_longest_chain_first():
    order: list[str] = []

    def run_stage(stage: str) -> bool:
        order.append(stage)
        return True

    # z and its chain go before a, which comes first by name; a and z3 tie and go by name
    run_dag({"a": set(), "z": set(), "z2": {"z"}, "z3": {"z", "z2"}}, run_stage, jobs=1)
    assert order == ["z", "z2", "a", "z3"]


def test_run_dag_order_and_parallelism():
    graph = pipeline()
    selected = select_stages(graph, ["final"], runnable)
    order: list[str] = []
    lock = threading.Lock()
    running = 0
    max_running = 0

    def run_stage(stage: str) -> bool:
        nonlocal running, max_running
        with lock:
            running += 1
            max_running = max(max_running, running)
            order.append(stage)
        threading.Event().wait(0.01)
        with lock:
            running -= 1
        return True

    results = run_dag(dependencies(graph, selected), run_stage, jobs=2)
    assert {stage: result.status for stage, result in results.items()} == dict.fromkeys(selected, Status.SUCCEEDED)
    assert max_running <= 2
    for stage in selected:
        for dep in graph.successors(stage):
            if dep in selected:
                assert order.index(dep) < order.index(stage)


def test_run_dag_skips_downstream_of_failure():
    graph = pipeline()
    selected = select_stages(graph, ["final"], runnable)

    def run_stage(stage: str) -> bool:
        if stage == "a":
            return False
        if stage == "c":
            raise RuntimeError("boom")
        return True

    results = run_dag(dependencies(graph, selected), run_stage, jobs=3)
    assert {stage: result.status for stage, result in results.items()} == {
        "a": Status.FAILED,
        "rwzi": Status.SUCCEEDED,
        "c": Status.FAILED,
        "b": Status.SKIPPED,
        "merge": Status.SKIPPED,
        "final": Status.SKIPPED,
    }
    assert results["b"] == Result(Status.SKIPPED)


def test_run_dag_detects_cycle():
    with pytest.raises(AssertionError, match="cycle"):
        run_dag({"a": {"b"}, "b": {"a"}}, lambda _: True, jobs=1)


def test_run_dag_stagger_and_duration():
    def run_stage(stage: str) -> bool:
        threading.Event().wait(0.05)
        return True

    results = run_dag({"a": set(), "b": set(), "c": {"a"}}, run_stage, jobs=3, stagger=0.1)
    assert all(result.status == Status.SUCCEEDED for result in results.values())
    # Durations are measured in the worker, not including the stagger waits in the scheduler
    assert all(0.04 < result.seconds < 0.09 for result in results.values())


class FakeEntry:
    """A dependency or output with a DVC status."""

    def __init__(self, status: str | None = None):
        self._status = {} if status is None else {"path": status}

    def status(self) -> dict[str, str]:
        return self._status


class FakeStage:
    """A stage with the attributes that `changed` uses."""

    def __init__(self, *statuses: str | None, changed_stage: bool = False, always_changed: bool = False):
        self.deps = [FakeEntry(status) for status in statuses]
        self.outs = [FakeEntry()]
        self._changed_stage = changed_stage
        self.always_changed = always_changed

    def changed_stage(self) -> bool:
        return self._changed_stage


@pytest.mark.parametrize(
    ("stage", "expected"),
    [
        (FakeStage(None), False),
        # missing data is pulled at its locked version
        (FakeStage("deleted", "not in cache"), False),
        (FakeStage("deleted", "modified"), True),
        (FakeStage(None, changed_stage=True), True),
        (FakeStage(None, always_changed=True), True),
    ],
)
def test_changed(stage, expected):
    assert changed(stage) is expected


def test_check_environment(tmp_path, monkeypatch):
    monkeypatch.setenv("RIBASIM_HOME", str(tmp_path / "ribasim"))
    with pytest.raises(AssertionError, match="No Ribasim core"):
        check_environment(tmp_path, ["a"])
    cli = tmp_path / "ribasim/bin" / ("ribasim.exe" if sys.platform == "win32" else "ribasim")
    cli.parent.mkdir(parents=True)
    cli.touch()
    with pytest.raises(AssertionError, match="No credentials"):
        check_environment(tmp_path, ["a"])
    (tmp_path / ".env").touch()
    check_environment(tmp_path, ["a"])


def test_check_environment_delwaq(tmp_path, monkeypatch):
    """The delwaq stage needs the Delft3D installation of D3D_HOME, which is only checked if it runs."""
    monkeypatch.setenv("RIBASIM_HOME", str(tmp_path / "ribasim"))
    cli = tmp_path / "ribasim/bin" / ("ribasim.exe" if sys.platform == "win32" else "ribasim")
    cli.parent.mkdir(parents=True)
    cli.touch()
    (tmp_path / ".env").touch()
    d3d_home = tmp_path / "d3d"
    monkeypatch.setattr("ribasim_nl.delwaq.settings.d3d_home", d3d_home)
    check_environment(tmp_path, ["a"])
    with pytest.raises(FileNotFoundError, match="D3D_HOME"):
        check_environment(tmp_path, ["a", "delwaq"])
    (d3d_home / "bin").mkdir(parents=True)
    check_environment(tmp_path, ["a", "delwaq"])
