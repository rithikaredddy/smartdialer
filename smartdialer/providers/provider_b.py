"""Provider B: the "bad" vendor. Same call semantics as Provider A but
deliberately unreliable in exactly the ways the assignment calls out:
slower, occasional timeouts (silently hangs - the caller must time it out),
duplicate event delivery, and out-of-order event delivery.

The dialer code never special-cases this provider. All of the chaos is
absorbed by state_machine.apply_call_event (idempotency + rank checks) and
by the call_allocator's own setup-timeout watchdog - exactly the seam the
assignment says should exist ("Your dialer shouldn't have to know the
internal details of either provider").
"""
from __future__ import annotations

import asyncio
import itertools
import random

from smartdialer.models import CallState
from smartdialer.providers.base import EmitFn, ProviderEvent, RollingHealth, make_event_id, now


class ProviderB:
    name = "provider_b"

    def __init__(
        self,
        time_scale: float = 0.02,
        setup_failure_rate: float = 0.06,
        timeout_rate: float = 0.05,
        duplicate_rate: float = 0.15,
        reorder_rate: float = 0.15,
        seed: int | None = None,
    ):
        self.time_scale = time_scale
        self.setup_failure_rate = setup_failure_rate
        self.timeout_rate = timeout_rate
        self.duplicate_rate = duplicate_rate
        self.reorder_rate = reorder_rate
        self._rng = random.Random(seed)
        self._health = RollingHealth(window=50)
        self._seq = itertools.count(1)

    def health(self) -> float:
        return self._health.score

    def recent_stats(self) -> dict:
        return {
            "provider": self.name,
            "health": self.health(),
            "total_calls": self._health.total_calls,
            "total_failures": self._health.total_failures,
            "total_timeouts": self._health.total_timeouts,
            "total_duplicate_events": self._health.total_duplicate_events,
            "total_out_of_order_events": self._health.total_out_of_order_events,
        }

    async def _emit_maybe_dup(self, emit: EmitFn, ev: ProviderEvent) -> None:
        await emit(ev)
        if self._rng.random() < self.duplicate_rate:
            self._health.total_duplicate_events += 1
            await asyncio.sleep(self._rng.uniform(0.01, 0.05) * self.time_scale)
            # Same event_id re-delivered - a real webhook retry, not a new event.
            await emit(ev)

    async def place_call(
        self,
        call_id: str,
        borrower_phone: str,
        emit: EmitFn,
        *,
        answer_probability: float,
        avg_talk_seconds: float,
    ) -> None:
        self._health.total_calls += 1
        t = self.time_scale

        await asyncio.sleep(self._rng.uniform(0.1, 0.4) * t)

        if self._rng.random() < self.timeout_rate:
            # Silent hang: provider never emits again for this call. The
            # allocator's own watchdog timeout is what has to save us here -
            # there is deliberately no FAILED event coming.
            self._health.total_timeouts += 1
            self._health.record(False)
            return

        if self._rng.random() < self.setup_failure_rate:
            self._health.total_failures += 1
            self._health.record(False)
            await self._emit_maybe_dup(
                emit, ProviderEvent(make_event_id(call_id, CallState.FAILED, next(self._seq)), call_id, CallState.FAILED, now())
            )
            return

        initiated = ProviderEvent(make_event_id(call_id, CallState.INITIATED, next(self._seq)), call_id, CallState.INITIATED, now())
        await asyncio.sleep(self._rng.uniform(0.1, 0.3) * t)
        ringing = ProviderEvent(make_event_id(call_id, CallState.RINGING, next(self._seq)), call_id, CallState.RINGING, now())

        # Reorder INITIATED/RINGING some of the time - fire both, scramble which lands first.
        if self._rng.random() < self.reorder_rate:
            self._health.total_out_of_order_events += 1
            await self._emit_maybe_dup(emit, ringing)
            await self._emit_maybe_dup(emit, initiated)
        else:
            await self._emit_maybe_dup(emit, initiated)
            await self._emit_maybe_dup(emit, ringing)

        await asyncio.sleep(self._rng.uniform(0.5, 1.5) * t)
        answered = self._rng.random() < answer_probability
        if not answered:
            self._health.record(True)
            await self._emit_maybe_dup(
                emit, ProviderEvent(make_event_id(call_id, CallState.FAILED, next(self._seq)), call_id, CallState.FAILED, now())
            )
            return

        self._health.record(True)
        answered_ev = ProviderEvent(make_event_id(call_id, CallState.ANSWERED, next(self._seq)), call_id, CallState.ANSWERED, now())
        await self._emit_maybe_dup(emit, answered_ev)

        await asyncio.sleep(self._rng.uniform(0.02, 0.1) * t)
        connected_ev = ProviderEvent(make_event_id(call_id, CallState.CONNECTED, next(self._seq)), call_id, CallState.CONNECTED, now())

        talk = max(5.0, self._rng.gauss(avg_talk_seconds, avg_talk_seconds * 0.3))
        completed_ev = ProviderEvent(make_event_id(call_id, CallState.COMPLETED, next(self._seq)), call_id, CallState.COMPLETED, now())

        # Occasionally deliver COMPLETED before CONNECTED lands (classic
        # out-of-order webhook race) - exactly the brief's
        # "COMPLETED, ANSWERED, RINGING" style example.
        if self._rng.random() < self.reorder_rate:
            self._health.total_out_of_order_events += 1
            await asyncio.sleep(talk * t)
            await self._emit_maybe_dup(emit, completed_ev)
            await self._emit_maybe_dup(emit, connected_ev)
        else:
            await self._emit_maybe_dup(emit, connected_ev)
            await asyncio.sleep(talk * t)
            await self._emit_maybe_dup(emit, completed_ev)
