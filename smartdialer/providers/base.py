"""Provider interface. The dialer only ever talks to this abstraction -
call_allocator.py has zero knowledge of which concrete provider is behind it,
and can hot-swap providers per-call (e.g. failover from A to B) without any
branching in dialer code.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Awaitable, Callable, Protocol

from smartdialer.models import CallState


@dataclass
class ProviderEvent:
    event_id: str
    call_id: str
    state: CallState
    at: float


EmitFn = Callable[[ProviderEvent], Awaitable[None]]


class TelecomProvider(Protocol):
    name: str

    async def place_call(
        self,
        call_id: str,
        borrower_phone: str,
        emit: EmitFn,
        *,
        answer_probability: float,
        avg_talk_seconds: float,
    ) -> None:
        """Simulate the full lifecycle of one outbound call, delivering
        events to `emit` as they occur. Must not raise for ordinary call
        outcomes (no answer, busy, failure) - those are terminal events,
        not exceptions. May raise only for a hard transport error."""
        ...

    def health(self) -> float:
        """Rolling 0..1 success indicator (1 - recent error/timeout rate),
        read by the Safety Controller and the predictive pacing engine."""
        ...

    def recent_stats(self) -> dict:
        """Small dict of counters for observability/tests."""
        ...


class RollingHealth:
    """Shared helper: tracks a bounded window of call outcomes so providers
    can report a meaningful, decaying health score instead of a lifetime
    average that never recovers after a bad patch."""

    def __init__(self, window: int = 50):
        self.window = window
        self._outcomes: list[bool] = []  # True = success (setup completed), False = failure/timeout
        self.total_calls = 0
        self.total_failures = 0
        self.total_timeouts = 0
        self.total_duplicate_events = 0
        self.total_out_of_order_events = 0

    def record(self, success: bool) -> None:
        self._outcomes.append(success)
        if len(self._outcomes) > self.window:
            self._outcomes.pop(0)

    @property
    def score(self) -> float:
        if not self._outcomes:
            return 1.0
        return sum(self._outcomes) / len(self._outcomes)


def make_event_id(call_id: str, state: CallState, seq: int) -> str:
    return f"{call_id}:{state.value}:{seq}"


def now() -> float:
    return time.time()
