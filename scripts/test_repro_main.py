"""Tests for the catch-up runs of scripts/repro_main.py and their timer in scripts/install_repro_main.py"""

import subprocess
import sys
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import repro_main
from install_repro_main import service_unit, timer_unit
from repro_main import (
    BRANCH_PATTERN,
    LOCKED,
    MARKER,
    added_commits,
    branch_name,
    changed_files,
    check_no_secrets,
    check_private,
    check_worktree,
    compare_results,
    previous_run,
    publish_figures,
    repro_command,
    superseded,
)


def git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """A repository with the locked files committed, and `origin/main` at that commit."""
    git(tmp_path, "init", "--quiet", "--initial-branch=main")
    git(tmp_path, "config", "user.email", "test@example.com")
    git(tmp_path, "config", "user.name", "Test")
    git(tmp_path, "config", "commit.gpgsign", "false")
    for path in LOCKED:
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / path).write_text("run 1\n")
    git(tmp_path, "add", ".")
    git(tmp_path, "commit", "--quiet", "--no-verify", "--message", "run 1")
    git(tmp_path, "update-ref", "refs/remotes/origin/main", "HEAD")
    return tmp_path


def commit(repo: Path, path: str, text: str) -> str:
    """Commit a file, move `origin/main` to it, and return the commit."""
    (repo / path).write_text(text)
    git(repo, "add", path)
    git(repo, "commit", "--quiet", "--no-verify", "--message", f"change {path}")
    git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    return git(repo, "rev-parse", "HEAD")


def commit_files(repo: Path, files: dict[str, str]) -> str:
    """Commit files on the current branch, and return the commit."""
    for path, text in files.items():
        (repo / path).write_text(text)
    git(repo, "add", *files)
    git(repo, "commit", "--quiet", "--no-verify", "--message", f"change {', '.join(files)}")
    return git(repo, "rev-parse", "HEAD")


@pytest.mark.parametrize("found", [True, False], ids=["pull-request", "pushed"])
def test_previous_run(repo: Path, monkeypatch: pytest.MonkeyPatch, found: bool):
    # A pull request runs, while another pull request and a catch-up run are merged
    git(repo, "switch", "--quiet", "--create", "pr")
    commit_files(repo, {"b.py": "b = 1\n"})
    ran = commit_files(repo, dict.fromkeys(LOCKED, "run pr\n"))
    git(repo, "switch", "--quiet", "main")
    other = commit_files(repo, {"a.py": "a = 1\n"})
    commit_files(repo, dict.fromkeys(LOCKED, "run 2\n"))
    # It is squash merged with its own run, and followed by another pull request
    recorded = commit_files(repo, {"b.py": "b = 1\n"} | dict.fromkeys(LOCKED, "run pr\n"))
    base = commit_files(repo, {"c.py": "c = 1\n"})

    git(repo, "remote", "add", "origin", str(repo))
    git(repo, "update-ref", "refs/pull/7/head", ran)
    monkeypatch.setattr(repro_main, "merged_pull_request", lambda root, commit: 7 if found else None)
    previous = previous_run(repo, base)
    assert previous == ((recorded, ran) if found else (recorded, recorded))
    # The catch-up run and the recorded pull request itself are left out
    assert added_commits(repo, base, *previous) == ([base, other] if found else [base])


@pytest.mark.parametrize("ref", [False, True], ids=["fetch-fails", "other-metrics"])
def test_previous_run_not_found(repo: Path, monkeypatch: pytest.MonkeyPatch, ref: bool):
    first = git(repo, "rev-parse", "HEAD")
    recorded = commit_files(repo, dict.fromkeys(LOCKED, "run 2\n"))
    base = commit_files(repo, {"c.py": "c = 1\n"})
    git(repo, "remote", "add", "origin", str(repo))
    if ref:
        git(repo, "update-ref", "refs/pull/8/head", first)
    monkeypatch.setattr(repro_main, "merged_pull_request", lambda root, commit: 8)
    assert previous_run(repo, base) == (recorded, recorded)


def test_branch_name():
    name = branch_name(datetime(2026, 10, 28, 1, 13))
    assert name == "repro-main-20261028-0113"
    assert BRANCH_PATTERN.fullmatch(name)
    assert not BRANCH_PATTERN.fullmatch("repro-main")
    assert not BRANCH_PATTERN.fullmatch("main")


def test_repro_command():
    assert repro_command(full=False) == ["pixi", "run", "repro-local", "--incremental", "--push", "--no-publish"]
    assert repro_command(full=True) == ["pixi", "run", "repro-local", "--push", "--no-publish"]


def test_superseded(repo: Path):
    base = git(repo, "rev-parse", "HEAD")
    assert not superseded(repo, base)
    # Code changes on main do not supersede a run, a new run on main does
    commit(repo, "code.py", "x = 1\n")
    assert not superseded(repo, base)
    commit(repo, "dvc.lock", "run 2\n")
    assert superseded(repo, base)


def test_superseded_by_metrics(repo: Path):
    base = git(repo, "rev-parse", "HEAD")
    commit(repo, LOCKED[1], "run 2\n")
    assert superseded(repo, base)


def test_check_worktree(repo: Path):
    with pytest.raises(AssertionError, match="not the worktree"):
        check_worktree(repo)
    (repo / ".git" / MARKER).write_text("")
    assert check_worktree(repo) == git(repo, "rev-parse", "HEAD")

    (repo / "dvc.lock").write_text("changed\n")
    assert changed_files(repo) == ["dvc.lock"]
    with pytest.raises(AssertionError, match="has changes"):
        check_worktree(repo)
    git(repo, "checkout", "--", "dvc.lock")

    git(repo, "update-ref", "refs/remotes/origin/main", "HEAD~0")
    commit(repo, "code.py", "x = 1\n")
    git(repo, "update-ref", "refs/remotes/origin/main", "HEAD~1")
    with pytest.raises(AssertionError, match="is not origin/main"):
        check_worktree(repo)


def test_check_private(tmp_path: Path):
    path = tmp_path / ".env"
    check_private(path)  # a missing file is fine
    path.write_text("SECRET=x\n")
    path.chmod(0o644)
    with pytest.raises(AssertionError, match="accessible by others"):
        check_private(path)
    path.chmod(0o600)
    check_private(path)


@pytest.mark.parametrize("returncode", [0, 1])
def test_publish_figures_does_not_stop_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], returncode: int
):
    commands = []

    def fake_run(args: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        commands.append(args)
        return subprocess.CompletedProcess(args, returncode)

    monkeypatch.setattr(subprocess, "run", fake_run)
    publish_figures(tmp_path)
    assert commands == [["pixi", "run", "docs-figures", "--pull", "--publish"]]
    assert ("failed" in capsys.readouterr().out) == (returncode != 0)


def test_compare_results(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    commands = []

    def fake_run(args: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        commands.append(args)
        return subprocess.CompletedProcess(args, 0, stdout="| node_id |\n")

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert "| node_id |" in compare_results(tmp_path, "abc")
    assert commands == [["pixi", "run", "compare-runs", "--base", "abc"]]


@pytest.mark.parametrize(
    "error", [subprocess.CalledProcessError(1, "pixi"), subprocess.TimeoutExpired("pixi", 1)], ids=["fails", "timeout"]
)
def test_compare_results_does_not_stop_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: subprocess.SubprocessError
):
    def fake_run(args: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        raise error

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert "not compared" in compare_results(tmp_path, "abc")


def test_check_no_secrets(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s3cr3t-value-1234")
    monkeypatch.delenv("GH_TOKEN", raising=False)
    check_no_secrets("The KGE of Lobith is 0.99")
    with pytest.raises(AssertionError, match="AWS_SECRET_ACCESS_KEY"):
        check_no_secrets("key s3cr3t-value-1234 leaked")


def test_service_unit(tmp_path: Path):
    git_dir = tmp_path / ".git/worktrees/repro-main"
    unit = service_unit(tmp_path, git_dir, "/usr/bin")
    lines = unit.splitlines()
    marker = lines.index(f"ExecStartPre=/usr/bin/test -f {git_dir / MARKER}")
    checkout = next(i for i, line in enumerate(lines) if "checkout --quiet --force" in line)
    # The worktree is only reset after checking that it is the one for this
    assert marker < checkout
    assert "NoNewPrivileges=yes" in lines
    assert f"WorkingDirectory={tmp_path}" in lines


def test_timer_unit():
    assert "OnCalendar=*-*-* 01:13:00" in timer_unit("01:13").splitlines()
