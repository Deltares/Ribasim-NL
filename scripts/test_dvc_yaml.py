"""Checks of the deps of the stages in dvc.yaml that need no data."""

import ast
import shlex
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
from dvc.repo import Repo
from dvc.stage import PipelineStage, Stage

sys.path.insert(0, str(Path(__file__).parent))
from clean import untracked_deps

ROOT = Path(__file__).parents[1]
PACKAGE = "src/ribasim_nl/ribasim_nl"


@pytest.fixture(scope="module")
def repo() -> Iterator[Repo]:
    with Repo(str(ROOT)) as repo:
        yield repo


@pytest.fixture(scope="module")
def stages(repo: Repo) -> list[Stage]:
    stages: list[Stage] = [stage for stage in repo.index.stages if isinstance(stage, PipelineStage) and stage.cmd]
    assert stages, "No stages in dvc.yaml"
    return stages


def deps(stage: Stage) -> list[str]:
    """Return the deps of a stage relative to the repository root."""
    return [Path(dep.fs_path).relative_to(ROOT).as_posix() for dep in stage.deps]


def is_dep(path: Path, stage_deps: list[str]) -> bool:
    """Whether a path is a dep of a stage, or in a directory that is."""
    rel = path.relative_to(ROOT).as_posix()
    return any(rel == dep or rel.startswith(dep + "/") for dep in stage_deps)


def scripts(stage: Stage) -> list[Path]:
    """Return the Python scripts that the commands of a stage run."""
    assert stage.cmd, f"Stage {stage.addressing} has no command"
    cmds = [stage.cmd] if isinstance(stage.cmd, str) else list(stage.cmd)
    return [ROOT / arg for cmd in cmds for arg in shlex.split(cmd) if arg.endswith(".py")]


def local_modules(script: Path) -> set[Path]:
    """Return the modules next to a script that it imports, also indirectly, since Python looks there first."""
    found: set[Path] = set()
    todo = [script]
    while todo:
        tree = ast.parse(todo.pop().read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module is not None:
                names = [node.module]
            else:
                continue
            for name in names:
                parts = name.split(".")
                for i in range(1, len(parts) + 1):
                    path = script.parent.joinpath(*parts[:i])
                    for module in [path.with_name(f"{path.name}.py"), path / "__init__.py"]:
                        if module.is_file() and module not in found:
                            found.add(module)
                            todo.append(module)
    return found


def test_scripts_and_package_are_deps(stages: list[Stage]):
    """Every stage depends on the scripts it runs, and on the package that all stages import."""
    for stage in stages:
        stage_deps = deps(stage)
        assert PACKAGE in stage_deps, f"Stage {stage.addressing} does not depend on {PACKAGE}"
        for script in scripts(stage):
            assert script.is_file(), f"Stage {stage.addressing} runs {script}, which does not exist"
            assert is_dep(script, stage_deps), f"Stage {stage.addressing} does not depend on its script {script}"


def test_local_modules_are_deps(stages: list[Stage]):
    """Every stage depends on the modules next to its scripts that they import."""
    for stage in stages:
        stage_deps = deps(stage)
        for script in scripts(stage):
            for module in local_modules(script):
                assert is_dep(module, stage_deps), f"Stage {stage.addressing} imports {module}, not a dep"


def test_deps_are_tracked(repo: Repo, stages: list[Stage]):
    """Every dep is tracked by git or DVC, so it can be pulled, see `scripts/clean.py`."""
    assert untracked_deps(repo, stages) == []


def test_local_modules(tmp_path):
    script = tmp_path / "script.py"
    script.write_text("import os\nfrom helper import f\nimport package.sub\n")
    (tmp_path / "helper.py").write_text("import other\n")
    (tmp_path / "other.py").write_text("")
    (tmp_path / "package").mkdir()
    (tmp_path / "package/__init__.py").write_text("")
    (tmp_path / "package/sub.py").write_text("")
    modules = {"helper.py", "other.py", "package/__init__.py", "package/sub.py"}
    assert local_modules(script) == {tmp_path / module for module in modules}
