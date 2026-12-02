"""Clock abstraction and deterministic UTC ISO-8601 millisecond formatting."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Protocol


class Clock(Protocol):
    """Injected clock boundary so domain and tests never call the system clock directly."""

    def now(self) -> datetime: ...


class SystemClock:
    """Production UTC wall clock."""

    def now(self) -> datetime:
        return datetime.now(tz=UTC)


class FakeClock:
    """Deterministic controllable clock for unit tests."""

    def __init__(self, initial: datetime | None = None) -> None:
        if initial is None:
            self._current = datetime(2026, 12, 2, 10, 0, 0, tzinfo=UTC)
        elif initial.tzinfo is None:
            self._current = initial.replace(tzinfo=UTC)
        else:
            self._current = initial.astimezone(UTC)

    def now(self) -> datetime:
        return self._current

    def advance(self, *, milliseconds: int = 0, seconds: int = 0) -> datetime:
        self._current = self._current + timedelta(milliseconds=milliseconds, seconds=seconds)
        return self._current

    def set(self, dt: datetime) -> datetime:
        self._current = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
        return self._current


def format_iso_utc_ms(dt: datetime) -> str:
    """Format a datetime as ISO-8601 UTC with millisecond precision and trailing 'Z'."""
    utc_dt = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    millis = utc_dt.microsecond // 1000
    return f"{utc_dt:%Y-%m-%dT%H:%M:%S}.{millis:03d}Z"


def parse_iso_utc(raw: str) -> datetime:
    """Parse an ISO-8601 timestamp string into a UTC-aware datetime."""
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("Timestamp must include timezone designator")
    return dt.astimezone(UTC)
