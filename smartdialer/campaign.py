"""Campaign orchestrator: the tick loop that ties pacing -> safety -> the
allocator together.

Architectural invariant (see safety_controller.py's module docstring for the
full argument): this is the ONLY code path that is allowed to turn a pacing
decision into real dials. Each tick it does exactly three things, in order:

    1. Build a fresh CampaignSnapshot from the store + rolling metrics.
    2. Ask the configured pacer (Progressive or Predictive) for a
       PacingRequest - a plain int and a reason string, nothing more.
    3. Hand that request to SafetyController.review() and dial ONLY the
       number of calls it approves, never request.requested_calls directly.

There is no other function anywhere in this codebase that calls
CallAllocator.launch_batch with pacer output. That is what makes the Safety
Controller structurally non-bypassable rather than "bypassable in theory but
nobody does it": the pacer never receives a reference to the allocator, and
this loop never skips the review() call.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Optional, Protocol

from smartdialer.call_allocator import CallAllocator
from smartdialer.metrics import Metrics
from smartdialer.models import AgentState, CallState
from smartdialer.pacing.base import PacingRequest
from smartdialer.providers.base import TelecomProvider
from smartdialer.safety_controller import SafetyController
from smartdialer.snapshot import CampaignSnapshot
from smartdialer.store import InMemoryStore


class Pacer(Protocol):
    name: str

    def decide(self, snap: CampaignSnapshot) -> PacingRequest: ...


@dataclass
class CampaignConfig:
    campaign_id: str
    provider_name: str
    answer_probability: float = 0.35
    avg_talk_seconds: float = 180.0
    horizon_seconds: float = 30.0  # forecast window, in simulated call-time seconds
    tick_seconds: float = 5.0  # simulated seconds between pacing decisions
    default_avg_talk_seconds: float = 180.0  # used until any call has completed


class Campaign:
    def __init__(
        self,
        config: CampaignConfig,
        store: InMemoryStore,
        providers: dict[str, TelecomProvider],
        pacer: Pacer,
        safety: SafetyController,
        allocator: CallAllocator,
        metrics: Metrics,
    ):
        self.config = config
        self.store = store
        self.providers = providers
        self.pacer = pacer
        self.safety = safety
        self.allocator = allocator
        self.metrics = metrics
        self._call_tasks: list[asyncio.Task] = []
        self.ticks_run = 0

    def build_snapshot(self) -> CampaignSnapshot:
        agents = self.store.list_agents()
        available = sum(1 for a in agents if a.state == AgentState.AVAILABLE)
        connected = sum(1 for a in agents if a.state == AgentState.CONNECTED)
        wrap_up = sum(1 for a in agents if a.state == AgentState.WRAP_UP)

        total_talk = sum(a.total_talk_seconds for a in agents)
        total_completed = sum(a.completed_calls for a in agents)
        avg_talk = (total_talk / total_completed) if total_completed else self.config.default_avg_talk_seconds

        calls = self.store.list_calls()
        calls_ringing = sum(1 for c in calls if c.state in (CallState.INITIATED, CallState.RINGING))

        provider = self.providers[self.config.provider_name]

        return CampaignSnapshot(
            available_agents=available,
            connected_agents=connected,
            wrap_up_agents=wrap_up,
            calls_ringing=calls_ringing,
            avg_talk_seconds=avg_talk,
            avg_wrap_seconds=self.allocator.wrap_seconds,
            horizon_seconds=self.config.horizon_seconds,
            rolling_answer_rate=self.metrics.rolling_answer_rate,
            provider_health=provider.health(),
            recent_abandon_rate=self.metrics.recent_abandon_rate,
        )

    def tick(self) -> None:
        """One pacing decision. Synchronous on purpose - it only ever
        *launches* async call tasks (fire-and-forget), it never awaits a
        live call, so a slow/stuck call can never stall the pacing loop
        itself."""
        snap = self.build_snapshot()
        request = self.pacer.decide(snap)
        decision = self.safety.review(request, snap)

        self.metrics.log_decision(
            pacing_mode=request.mode,
            requested=request.requested_calls,
            approved=decision.approved_calls,
            action=decision.action,
            pacing_reason=request.reason,
            safety_reason=decision.reason,
        )

        if decision.approved_calls > 0:
            new_tasks = self.allocator.launch_batch(
                campaign_id=self.config.campaign_id,
                count=decision.approved_calls,
                mode=request.mode,
                provider_name=self.config.provider_name,
                answer_probability=self.config.answer_probability,
                avg_talk_seconds=self.config.avg_talk_seconds,
                metrics=self.metrics,
            )
            self._call_tasks.extend(new_tasks)

        self.ticks_run += 1

    async def run(self, num_ticks: int, *, time_scale: float = 0.02) -> None:
        """Runs `num_ticks` pacing decisions, sleeping `tick_seconds`
        (compressed by `time_scale`) of simulated wall-clock time between
        each - the same compression the allocator/providers use, so a
        multi-minute simulated campaign finishes in real seconds."""
        for _ in range(num_ticks):
            self.tick()
            await asyncio.sleep(self.config.tick_seconds * time_scale)
        await self.drain()

    async def drain(self) -> None:
        """Wait for every in-flight call task launched by this campaign to
        finish (including their wrap-up sleep) before reporting results."""
        pending = [t for t in self._call_tasks if not t.done()]
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    @property
    def outstanding_calls(self) -> int:
        return sum(1 for t in self._call_tasks if not t.done())
