"""jobs.pulse() asks the server; a run that failed for good reaches Sentry once (a fake one: nothing is sent)."""

import contextlib
import sys
import types

import pytest

from pamfilico_jobs import Jobs, NonRetryable, sentry
from pamfilico_jobs.context import Context


class FakeHttp:
    def __init__(self):
        self.calls = []

    def request(self, method, path, **options):
        self.calls.append((method, path, options.get("params")))
        return {"data": {"app": "core", "environments": []}}


@pytest.fixture
def jobs(monkeypatch):
    http = FakeHttp()
    monkeypatch.setattr(Jobs, "http", property(lambda self: http))
    return Jobs(mode="remote")


@pytest.fixture
def told(monkeypatch):
    """What reached the fake Sentry: [(exception, tags)]."""
    found = []

    class Scope:
        def __init__(self):
            self.tags = {}

        def set_tag(self, name, value):
            self.tags[name] = value

        def capture_exception(self, exc):
            found.append((exc, self.tags))

    fake = types.ModuleType("sentry_sdk")
    fake.new_scope = lambda: contextlib.nullcontext(Scope())
    monkeypatch.setitem(sys.modules, "sentry_sdk", fake)
    monkeypatch.setattr(sentry, "_last_told", {})
    return found


def test_pulse_asks_the_server(jobs):
    assert jobs.pulse() == {"app": "core", "environments": []}
    jobs.pulse(app="ai", task="ai.signals.assess")
    assert jobs.http.calls == [("GET", "/pulse", {}), ("GET", "/pulse", {"app": "ai", "task": "ai.signals.assess"})]


def run_once(jobs, error, attempt, max_attempts=3):
    def fail(inp, ctx):
        raise error

    if jobs.registry.get("core.x.fail"):
        jobs.registry.get("core.x.fail").fn = fail
    else:
        jobs.task("core.x.fail")(lambda inp, ctx: jobs.current(inp, ctx))
    jobs.current = fail
    run = {"id": "run-1", "task": "core.x.fail", "claim_token": "t", "attempt": attempt, "max_attempts": max_attempts,
           "environment": "local", "subject": "lead:7"}
    jobs.worker("core")._execute(run, Context(run))


@pytest.mark.parametrize("error, attempt, times", [
    (ValueError("boom"), 1, 0), (ValueError("boom"), 3, 1), (NonRetryable("never"), 1, 1)])
def test_only_the_last_try_goes_to_sentry(jobs, told, error, attempt, times):
    run_once(jobs, error, attempt)
    assert len(told) == times
    if times:
        assert told[0][0] is error
        assert told[0][1] == {"jobs.task": "core.x.fail", "jobs.run_id": "run-1", "jobs.environment": "local", "jobs.subject": "lead:7"}


def test_the_same_failure_once_an_hour(jobs, told):
    for _ in range(3):
        run_once(jobs, ValueError("boom"), 3)
    assert len(told) == 1


def test_without_sentry_or_switched_off_nothing_happens(jobs, told, monkeypatch):
    monkeypatch.setenv("JOBS_SENTRY", "0")
    run_once(jobs, ValueError("boom"), 3)
    assert told == []
    monkeypatch.delenv("JOBS_SENTRY")
    monkeypatch.delitem(sys.modules, "sentry_sdk")
    run_once(jobs, ValueError("boom"), 3)
    assert told == []
