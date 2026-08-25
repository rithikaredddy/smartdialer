"""Provider A: the "good" vendor. Fast, reliable, low failure rate, in-order
single-delivery events. Used as the baseline to prove the dialer works at
all before stress-testing it against Provider B's chaos.
"""
from __future__ import annotations

import asyncio
import itertools
import random

from smartdialer.models import CallState
from smartdialer.providers.base import EmitFn, ProviderEvent, RollingHealth, make_event_id, now


class ProviderA:
    name = "provider_a"

    def __init__(self, time_scale: float = 0.02, setup_failure_rate: float = 0.02, seed: int | None = None):
        self.time_scale = time_scale
        self.setup_failure_rate = setup_failure_rate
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
        }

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

        await asyncio.sleep(self._rng.uniform(0.02, 0.08) * t)
        if self._rng.random() < self.setup_failure_rate:
            self._health.total_failures += 1
            self._health.record(False)
            await emit(ProviderEvent(make_event_id(call_id, CallState.FAILED, next(self._seq)), call_id, CallState.FAILED, now()))
            return

        await emit(ProviderEvent(make_event_id(call_id, CallState.INITIATED, next(self._seq)), call_id, CallState.INITIATED, now()))

        await asyncio.sleep(self._rng.uniform(0.05, 0.15) * t)
        await emit(ProviderEvent(make_event_id(call_id, CallState.RINGING, next(self._seq)), call_id, CallState.RINGING, now()))

        await asyncio.sleep(self._rng.uniform(0.3, 0.8) * t)
        answered = self._rng.random() < answer_probability
        if not answered:
            self._health.record(True)  # setup itself worked fine, just no answer
            await emit(ProviderEvent(make_event_id(call_id, CallState.FAILED, next(self._seq)), call_id, CallState.FAILED, now()))
            return

        self._health.record(True)
        await emit(ProviderEvent(make_event_id(call_id, CallState.ANSWERED, next(self._seq)), call_id, CallState.ANSWERED, now()))

        await asyncio.sleep(self._rng.uniform(0.02, 0.05) * t)
        await emit(ProviderEvent(make_event_id(call_id, CallState.CONNECTED, next(self._seq)), call_id, CallState.CONNECTED, now()))

        talk = max(5.0, self._rng.gauss(avg_talk_seconds, avg_talk_seconds * 0.2))
        await asyncio.sleep(talk * t)
        await emit(ProviderEvent(make_event_id(call_id, CallState.COMPLETED, next(self._seq)), call_id, CallState.COMPLETED, now()))
