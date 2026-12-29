"""A run that failed for good, told to Sentry. Only in a process that already uses ``sentry_sdk`` (this package does not
install or start it).

Why: the worker catches every exception and reports it to jobs, so Sentry never saw a failed job.

    tell_sentry(exc, run)     once an hour per task and exception type; JOBS_SENTRY=0 switches it off
"""

from __future__ import annotations

import os
import sys
import time

SAME_FAILURE_EVERY_S = 3600
_last_told: dict[tuple, float] = {}


def tell_sentry(exc: BaseException, run: dict) -> bool:
    sentry_sdk = sys.modules.get("sentry_sdk")
    if sentry_sdk is None or os.getenv("JOBS_SENTRY", "1") == "0":
        return False
    kind = (run["task"], type(exc).__name__)
    now = time.monotonic()
    if now - _last_told.get(kind, -SAME_FAILURE_EVERY_S) < SAME_FAILURE_EVERY_S:
        return False
    _last_told[kind] = now
    with sentry_sdk.new_scope() as scope:
        scope.set_tag("jobs.task", run["task"])
        scope.set_tag("jobs.run_id", run["id"])
        scope.set_tag("jobs.environment", run.get("environment") or "production")
        if run.get("subject"):
            scope.set_tag("jobs.subject", str(run["subject"])[:200])
        scope.capture_exception(exc)
    return True
