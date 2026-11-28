"""A client wrapper that rides out connection outages with a capped, backed-off retry."""

from __future__ import annotations

import random
import re
import sys
import time
from collections.abc import Callable, Iterator
from typing import Any, TypeVar

from clickhouse_tool.core import tracing
from clickhouse_tool.core.client.base import ChClient
from clickhouse_tool.core.errors import ClickhouseToolError, ConnectionFailed
from clickhouse_tool.core.exit_codes import ExitCode
from clickhouse_tool.core.models import RowSet, SqlStatement

# Seconds of continuous connection failure after which a long-running command gives up.
RECONNECT_CAP_S = 180.0
# The first wait; each next one doubles, up to ``BACKOFF_MAX_S``.
BACKOFF_START_S = 1.0
BACKOFF_MAX_S = 30.0
# Each wait is scaled by a random factor in 1 +- this share.
BACKOFF_JITTER = 0.2

_T = TypeVar("_T")
_CODE_PREFIX = re.compile(r"^(?:Code:\s*\d+\.?\s*)+")


class ReconnectGaveUp(ClickhouseToolError):
    """The connection stayed down for the whole reconnect cap."""

    exit_code = ExitCode.CONNECTION_FAILED


def is_connection_failure(exc: BaseException) -> bool:
    """Whether ``exc`` means the link is down, not that the server refused the statement."""
    if isinstance(exc, (ConnectionFailed, OSError, EOFError, TimeoutError)):
        return True
    try:
        from clickhouse_driver.errors import NetworkError, SocketTimeoutError
    except ImportError:  # pragma: no cover - the native extra is not installed
        return False
    return isinstance(exc, (NetworkError, SocketTimeoutError))


def short_reason(exc: BaseException) -> str:
    """One short line naming why the connection failed, without the stack or the driver preamble."""
    text = " ".join(str(exc).strip().split("\n", 1)[0].split())
    text = _CODE_PREFIX.sub("", text) or type(exc).__name__
    return text[:120]


def backoff_delay(attempt: int, draw: Callable[[], float] = random.random) -> float:
    """Seconds to wait before retry ``attempt`` (1 first): 1, 2, 4 ... with jitter, at most 30."""
    base = min(BACKOFF_START_S * float(2 ** (attempt - 1)), BACKOFF_MAX_S)
    jitter = 1 + BACKOFF_JITTER * (2 * draw() - 1)
    return min(base * jitter, BACKOFF_MAX_S)


def cap_text(seconds: float) -> str:
    """``3 min`` for whole minutes, else seconds."""
    if seconds >= 60 and seconds % 60 == 0:
        return f"{int(seconds // 60)} min"
    return f"{seconds:g} s"


def _say(text: str) -> None:
    print(text, file=sys.stderr, flush=True)


class ResilientClient:
    """Retry a statement on connection errors for up to ``cap_s`` seconds.

    One stderr line opens an outage and one closes it. Cap 0 retries nothing. Server errors pass through.
    """

    def __init__(
        self,
        inner: ChClient,
        *,
        cap_s: float = RECONNECT_CAP_S,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        draw: Callable[[], float] = random.random,
        say: Callable[[str], None] = _say,
    ) -> None:
        self._inner = inner
        self._cap = cap_s
        self._clock = clock
        self._sleep = sleep
        self._draw = draw
        self._say = say

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def ping(self) -> None:
        self._inner.ping()

    def execute(self, statement: SqlStatement) -> RowSet:
        return self._call(lambda: self._inner.execute(statement))

    def stream(self, statement: SqlStatement) -> Iterator[tuple[object, ...]]:
        return self._inner.stream(statement)

    def close(self) -> None:
        self._inner.close()

    def _call(self, run: Callable[[], _T]) -> _T:
        try:
            return run()
        except Exception as exc:
            if self._cap <= 0 or not is_connection_failure(exc):
                raise
            failure = exc
        began = self._clock()
        self._say(f"connection lost: {short_reason(failure)}, retrying (cap {cap_text(self._cap)})")
        attempts = 0
        while True:
            outage = self._clock() - began
            if outage >= self._cap:
                self._report(attempts, outage, failure, gave_up=True)
                raise ReconnectGaveUp(
                    f"gave up reconnecting after {cap_text(self._cap)}"
                ) from failure
            attempts += 1
            self._sleep(min(backoff_delay(attempts, self._draw), self._cap - outage))
            try:
                result = run()
            except Exception as exc:
                if not is_connection_failure(exc):
                    raise
                failure = exc
                continue
            outage = self._clock() - began
            self._say(f"reconnected after {round(outage)}s")
            self._report(attempts, outage, failure, gave_up=False)
            return result

    def _report(
        self, attempts: int, outage: float, failure: BaseException, *, gave_up: bool
    ) -> None:
        tracing.mark(
            "cli.reconnect",
            attempts=attempts,
            outage_s=round(outage, 3),
            reason=type(failure).__name__,
            gave_up=gave_up,
        )
