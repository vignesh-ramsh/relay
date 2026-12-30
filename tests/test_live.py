"""The checks in tests/live, in a throw-away project with a real database and Redis (see arc.testing; needs ARC_TEST_PG_DSN)."""

from pathlib import Path

import pytest

from arc.testing import live_project


@pytest.fixture(scope="module")
def project(tmp_path_factory):
    with live_project(tmp_path_factory.mktemp("live"), Path(__file__).parents[2]) as project:
        yield project


@pytest.mark.parametrize("script", ["api_calls", "bulk_save", "clean_up", "commands", "dry_run", "filters", "hooks_and_cache", "named_locks", "streams", "table_names"])
def test_live(project, script):
    project.run(Path(__file__).parent / "live" / f"{script}.py")


def test_jobs_without_a_queue_worker(tmp_path):
    with live_project(tmp_path, Path(__file__).parents[2], ("pgdb", "relay")) as project:
        project.run(Path(__file__).parent / "live" / "jobs_without_worker.py")
