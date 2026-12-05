"""Sentry performance spans: one root span per command, per poll and per fetch.

Everything is a no-op until :func:`activate` runs, when Sentry starts. Spans
carry statement shapes with literals replaced by ``?``, never argument values.
"""

from __future__ import annotations

import contextlib
import re
import time
import uuid
from collections.abc import Iterable, Iterator
from contextlib import AbstractContextManager
from typing import Any

import sentry_sdk
from sentry_sdk.traces import Span

DEFAULT_SLOW_QUERY_S = 2.0
# A command transaction that stays open (metrics follow) stops adding query spans here.
MAX_QUERY_SPANS = 200
_MAX_SQL_CHARS = 1024
_RUN_OPTIONS = {
    "fetch_slice": ("--fetch-slice",),
    "slowdown": ("--slowdown",),
    "interval": ("--interval",),
    "delay": ("--delay",),
}
_FORMATS = frozenset({"table", "json", "ndjson", "toon"})

_COMMENT = re.compile(r"--[^\n]*|/\*.*?\*/", re.DOTALL)
_STRING = re.compile(r"'(?:[^'\\]|\\.|'')*'")
_PLACEHOLDER = re.compile(r"%\(\w+\)s|%s")
_NUMBER = re.compile(r"\b(?:0x[0-9a-fA-F]+|\d+(?:\.\d+)?)\b")
_LIST = re.compile(r"\(\s*\?(?:\s*,\s*\?)+\s*\)")
_SPACE = re.compile(r"\s+")
_FROM = re.compile(r"\bFROM\s+([\w.`]+)", re.IGNORECASE)


def scrub_sql(sql: str) -> str:
    """The statement's shape: comments gone, every literal and placeholder a ``?``."""
    text = _COMMENT.sub(" ", sql)
    text = _STRING.sub("?", text)
    text = _PLACEHOLDER.sub("?", text)
    text = _NUMBER.sub("?", text)
    text = _LIST.sub("(?)", text)
    return _SPACE.sub(" ", text).strip()[:_MAX_SQL_CHARS]


def table_of(sql: str) -> str | None:
    """The first ``FROM`` table of ``sql``, without quotes."""
    found = _FROM.search(sql)
    return found.group(1).replace("`", "") if found else None


class _State:
    def __init__(self) -> None:
        self.active = False
        self.slow_s = DEFAULT_SLOW_QUERY_S
        self.tags: dict[str, str] = {}
        self.root: Trace | None = None
        self.root_queries = 0


_state = _State()


def activate(slow_s: float = DEFAULT_SLOW_QUERY_S) -> None:
    """Turn spans on; call it after Sentry starts."""
    _state.active = True
    _state.slow_s = slow_s


def deactivate() -> None:
    """Turn spans off and forget the command state."""
    _state.active = False
    _state.tags = {}
    _state.root = None
    _state.root_queries = 0


def is_active() -> bool:
    return _state.active


class Trace:
    """A root or child span; every method does nothing for the disabled instance."""

    __slots__ = ("_span",)

    def __init__(self, span: Span | None) -> None:
        self._span = span

    def tag(self, key: str, value: object) -> None:
        if self._span is not None:
            self._span.set_attribute(key, str(value))

    def data(self, key: str, value: Any) -> None:
        if self._span is not None and value is not None:
            self._span.set_attribute(key, value)

    def fail(self) -> None:
        if self._span is not None:
            self._span.status = "error"

    def status(self, name: str) -> None:
        """Keep ``name`` as the ``outcome``; only ``internal_error`` marks the span failed."""
        self.data("outcome", name)
        if name == "internal_error":
            self.fail()

    def drop(self) -> None:
        """Forget the span without sending it; its finished children still go out."""
        self._span = None

    def finish(self) -> None:
        if self._span is not None:
            self._span.end()
            self._span = None

    @contextlib.contextmanager
    def bind(self) -> Iterator[Trace]:
        """Make this the current span of this thread, so :func:`span` nests under it."""
        if self._span is None:
            yield self
            return
        scope = sentry_sdk.get_current_scope()
        old = scope.span
        scope.span = self._span
        try:
            yield self
        finally:
            scope.span = old


_OFF = Trace(None)
_NOOP: AbstractContextManager[Trace] = contextlib.nullcontext(_OFF)


def begin(op: str, name: str, **data: Any) -> Trace:
    """Start a root span in a new trace, not current; it carries the command tags."""
    if not _state.active:
        return _OFF
    sentry_sdk.new_trace()
    root = Trace(
        sentry_sdk.start_span(
            name=name, attributes={"sentry.op": op, **_state.tags}, parent_span=None, active=False
        )
    )
    for key, value in data.items():
        root.data(key, value)
    return root


def span(op: str, description: str | None = None, **data: Any) -> AbstractContextManager[Trace]:
    """A child of the current span; yields a :class:`Trace` that finishes on exit."""
    if not _state.active:
        return _NOOP
    return _span(op, description, data)


@contextlib.contextmanager
def _span(op: str, description: str | None, data: dict[str, Any]) -> Iterator[Trace]:
    # With no current span the SDK would send this child as a root of its own.
    if sentry_sdk.get_current_span() is None:
        yield _OFF
        return
    with sentry_sdk.start_span(name=description or op, attributes={"sentry.op": op}) as child:
        trace = Trace(child)
        for key, value in data.items():
            trace.data(key, value)
        yield trace


def mark(op: str, **data: object) -> None:
    """Send a zero-length root span, e.g. for one skip line."""
    trace = begin(op, f"clickhouse-tool {op}", **data)
    trace.tag(op.rsplit(".", 1)[-1], "true")
    trace.finish()


def set_tag(key: str, value: object) -> None:
    """Add a tag to the command and to every later root span."""
    if not _state.active:
        return
    _state.tags[key] = str(value)
    if _state.root is not None:
        _state.root.tag(key, value)


def _option_value(argv: list[str], names: tuple[str, ...]) -> str | None:
    for i, token in enumerate(argv):
        if token in names and i + 1 < len(argv):
            return argv[i + 1]
        for name in names:
            if token.startswith(name + "="):
                return token.split("=", 1)[1]
    return None


def start_command(argv: Iterable[str], commands: frozenset[str]) -> None:
    """Open the root ``cli.command`` span; tags hold command, mode and format only."""
    if not _state.active:
        return
    args = list(argv)
    names = [token for token in args if token in commands]
    flags = {token.split("=", 1)[0] for token in args if token.startswith("--")}
    mode = "replay" if "--replay" in flags else "follow" if "--follow" in flags else "oneshot"
    fmt = _option_value(args, ("-f", "--format"))
    _state.tags = {
        "command": " ".join(names) or "none",
        "mode": mode,
        "run_id": uuid.uuid4().hex[:12],
    }
    for tag, option in _RUN_OPTIONS.items():
        value = _option_value(args, option)
        if value is not None:
            _state.tags[tag] = value
    if fmt in _FORMATS:
        _state.tags["output_format"] = str(fmt)
    _state.root_queries = 0
    root = begin("cli.command", f"clickhouse-tool {names[0] if names else 'none'}")
    sentry_sdk.get_current_scope().span = root._span
    _state.root = root


def finish_command(status: str = "ok") -> None:
    """Finish the command span; later calls do nothing."""
    root, _state.root = _state.root, None
    if root is None:
        return
    root.status(status)
    scope = sentry_sdk.get_current_scope()
    if scope.span is root._span:
        scope.span = None
    root.finish()


def flush(timeout: float = 1.5) -> None:
    """Wait up to ``timeout`` seconds to send queued spans; no-op while spans are off."""
    if _state.active:
        sentry_sdk.flush(timeout=timeout)


class QueryTrace:
    """Result details a ``db.query`` span records; the disabled instance ignores them."""

    __slots__ = ("_began", "_trace")

    def __init__(self, trace: Trace) -> None:
        self._trace = trace
        self._began = time.monotonic()

    def done(
        self, rows: int | None, query_id: str | None = None, read_bytes: int | None = None
    ) -> None:
        elapsed = time.monotonic() - self._began
        trace = self._trace
        trace.data("elapsed_s", round(elapsed, 3))
        if rows is not None:
            trace.data("rows", rows)
        if query_id:
            trace.data("query_id", query_id)
        if read_bytes is not None:
            trace.data("read_bytes", read_bytes)
        trace.tag("slow", elapsed > _state.slow_s)


class _NoQuery(QueryTrace):
    def __init__(self) -> None:
        super().__init__(_OFF)

    def done(
        self, rows: int | None, query_id: str | None = None, read_bytes: int | None = None
    ) -> None:
        return


_NO_QUERY = _NoQuery()


def query_span(sql: str, database: str) -> AbstractContextManager[QueryTrace]:
    """A ``db.query`` span for one statement; its text has every literal replaced."""
    if not _state.active:
        return contextlib.nullcontext(_NO_QUERY)
    if _state.root is not None:
        _state.root_queries += 1
        if _state.root_queries > MAX_QUERY_SPANS:
            return contextlib.nullcontext(_NO_QUERY)
    return _query_span(sql, database)


@contextlib.contextmanager
def _query_span(sql: str, database: str) -> Iterator[QueryTrace]:
    with span("db.query", scrub_sql(sql), **{"db.system": "clickhouse", "db.name": database}) as t:
        table = table_of(sql)
        if table:
            t.data("db.sql.table", table)
        query = QueryTrace(t)
        try:
            yield query
        except BaseException as exc:
            query.done(None)
            t.data("error_type", type(exc).__name__)
            t.fail()
            raise
