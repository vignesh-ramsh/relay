"""The checks in tests/live, in a throw-away project with a real database and Redis (see arc.testing; needs ARC_TEST_PG_DSN)."""

from pathlib import Path

import pytest

from arc.testing import live_project


@pytest.fixture(scope="module")
def project(tmp_path_factory):
    with live_project(tmp_path_factory.mktemp("live"), Path(__file__).parents[2]) as project:
        yield project


@pytest.mark.parametrize("script", ["api_calls", "clean_up", "commands", "streams"])
def test_live(project, script):
    project.run(Path(__file__).parent / "live" / f"{script}.py")
