"""Turns an approved call count into real (well, simulated) outbound calls:
claims borrowers, reserves agents, talks to a provider, and reconciles
every event that comes back - including the messy ones.

This module is where the three "explain how you prevent it" scenarios in
the brief are actually answered in code:

* Two workers racing for the same agent -> `reserve_any_available_agent`
  does an optimistic read-then-CAS; the loser gets `ConcurrencyConflict`
  and simply tries a different agent. See store.py's module docstring for
  why this generalizes to real distributed workers.
* An agent disappearing mid-call -> `_CallCtx.cas` catches
  `ConcurrencyConflict` (a concurrent `force_offline` bumped the version)
  and stops managing that agent for the rest of the call, instead of
  crashing the worker task.
* A provider that never responds (Provider B's silent timeout) -> the
  per-call watchdog in `_run_call` fails the call itself after
  `setup_timeout_seconds` with no event received at all.
"""
from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass
from typing import Optional

from smartdialer.models import Agent, AgentState, Call, CallState, next_id
from smartdialer.providers.base import ProviderEvent, TelecomProvider
from smartdialer.store import ConcurrencyConflict, InMemoryStore
from smartdialer.metrics import Metrics


async def reserve_any_available_agent(store: InMemoryStore, max_attempts: int = 8, rng: Optional[random.Random] = None) -> Optional[Agent]:
    """Optimistic reservation with retry-on-conflict. This is the direct
    answer to "two workers see the same available agent at almost the same
    time": both may pick agent X, both read the same version, both race
    into `cas_transition_agent` after a simulated network delay - exactly
    one wins (version still matches), the other gets ConcurrencyConflict
    and loops back to try a different candidate."""
    rng = rng or random
    for _ in range(max_attempts):
        candidates = store.available_agent_ids()
        if not candidates:
            return None
        agent_id = rng.choice(candidates)
        try:
            snap = store.get_agent(agent_id)
        except KeyError:
            continue
        if snap.state != AgentState.AVAILABLE:
            continue
        try:
            return await store.cas_transition_agent(agent_id, snap.version, AgentState.RESERVED)
        except ConcurrencyConflict:
            continue  # lost the race (or someone force-offlined it) - try another agent
    return None


async def claim_any_borrower(store: InMemoryStore, max_attempts: int = 8, rng: Optional[random.Random] = None) -> Optional[str]:
    rng = rng or random
    for _ in range(max_attempts):
        candidates = store.unclaimed_borrower_ids()
        if not candidates:
            return None
        borrower_id = rng.choice(candidates)
        try:
            b = store.cas_claim_borrower  # noqa: F841 (referenced for clarity)
        except AttributeError:
            return None
        try:
            version = store._borrower_version[borrower_id]  # internal, but this module and store co-evolve
        except KeyError:
            continue
        try:
            borrower = await store.cas_claim_borrower(borrower_id, version)
            return borrower.borrower_id
        except ConcurrencyConflict:
            continue
    return None


async def release_agent_if_active(store: InMemoryStore, agent_id: str) -> None:
    try:
        snap = store.get_agent(agent_id)
    except KeyError:
        return
    if snap.state in (AgentState.OFFLINE, AgentState.AVAILABLE):
        return
    try:
        await store.cas_transition_agent(agent_id, snap.version, AgentState.AVAILABLE)
    except ConcurrencyConflict:
        pass  # agent already moved on (e.g. went OFFLINE concurrently) - nothing to undo


@dataclass
class _CallCtx:
    call_id: Optional[str] = None
    agent_id: Optional[str] = None
    version: Optional[int] = None
    answered: bool = False
    dialing_confirmed: bool = False

    async def bind(self, store: InMemoryStore, agent: Agent) -> None:
        self.agent_id = agent.agent_id
        self.version = agent.version
        if self.call_id:
            # Persist onto the shared Call record too (not just this local
            # ctx) so anything reading the store - metrics, the recovery
            # reconciliation sweep - can see which agent a call is bound to,
            # even for predictive mode where binding happens at ANSWERED
            # time rather than up front.
            store.get_call(self.call_id).agent_id = agent.agent_id

    async def cas(self, store: InMemoryStore, target: AgentState) -> None:
        if not self.agent_id:
            return
        try:
            updated = await store.cas_transition_agent(self.agent_id, self.version, target)
            self.version = updated.version
        except ConcurrencyConflict:
            # Diverged underneath us - most likely the agent went OFFLINE
            # concurrently. Stop managing it; do not crash the call.
            self.agent_id = None


class CallAllocator:
    def __init__(self, store: InMemoryStore, providers: dict[str, TelecomProvider], time_scale: float = 0.02, setup_timeout_seconds: float = 6.0, wrap_seconds: float = 8.0):
        self.store = store
        self.providers = providers
        self.time_scale = time_scale
        self.setup_timeout_seconds = setup_timeout_seconds
        self.wrap_seconds = wrap_seconds

    def launch_batch(
        self,
        campaign_id: str,
        count: int,
        mode: str,
        provider_name: str,
        answer_probability: float,
        avg_talk_seconds: float,
        metrics: Metrics,
    ) -> list[asyncio.Task]:
        """Fire-and-forget: each call is one independent asyncio Task,
        standing in for "one unit of work a distributed worker would pick
        up." The campaign tick loop does not await these - it moves on to
        the next pacing decision immediately, the same way a real dialer
        doesn't block the control loop on live calls."""
        tasks = []
        for _ in range(count):
            tasks.append(
                asyncio.create_task(
                    self._run_call(campaign_id, mode, provider_name, answer_probability, avg_talk_seconds, metrics)
                )
            )
        return tasks

    async def _run_call(self, campaign_id: str, mode: str, provider_name: str, answer_probability: float, avg_talk_seconds: float, metrics: Metrics) -> None:
        borrower_id = await claim_any_borrower(self.store)
        if borrower_id is None:
            return  # campaign exhausted - nothing left to dial

        provider = self.providers[provider_name]
        call = Call(call_id=next_id("call"), campaign_id=campaign_id, borrower_id=borrower_id, provider_name=provider_name, mode=mode)
        self.store.create_call(call)
        ctx = _CallCtx(call_id=call.call_id)

        if mode == "progressive":
            agent = await reserve_any_available_agent(self.store)
            if agent is None:
                # Ticks can race: pacing said N agents were available, but by
                # the time we got here another batch already claimed them.
                # Fail closed rather than dial with no agent to hand off to.
                self.store.apply_call_event(call.call_id, f"no-agent:{call.call_id}", CallState.CANCELLED, time.time())
                metrics.calls_failed += 1
                return
            await ctx.bind(self.store, agent)
            self.store.apply_call_event(call.call_id, f"reserved:{call.call_id}", CallState.RESERVED, time.time())

        first_event = asyncio.Event()

        async def emit(ev: ProviderEvent) -> None:
            first_event.set()
            result = self.store.apply_call_event(ev.call_id, ev.event_id, ev.state, ev.at)
            if not result.applied:
                return  # duplicate / out-of-order / stale - state machine already logged it
            await self._on_applied_event(ev.state, mode, metrics, ctx)

        place_call_task = asyncio.create_task(
            provider.place_call(call.call_id, f"+91-{borrower_id}", emit, answer_probability=answer_probability, avg_talk_seconds=avg_talk_seconds)
        )

        try:
            await asyncio.wait_for(first_event.wait(), timeout=self.setup_timeout_seconds * self.time_scale * 40)
        except asyncio.TimeoutError:
            # Silent provider hang (Provider B's timeout_rate path): nothing
            # ever arrived. Fail the call ourselves and release any agent we
            # were holding - this is the caller-side watchdog the brief asks
            # for ("your dialer shouldn't have to know the internal details
            # of either provider", but it does have to protect itself).
            place_call_task.cancel()
            self.store.apply_call_event(call.call_id, f"watchdog-timeout:{call.call_id}", CallState.FAILED, time.time())
            metrics.calls_failed += 1
            if not ctx.answered:
                metrics.record_call_answered(False)
            await release_agent_if_active(self.store, ctx.agent_id) if ctx.agent_id else None
            return

        await place_call_task

        final_call = self.store.get_call(call.call_id)
        if final_call.state not in (CallState.COMPLETED,):
            # Any other terminal outcome (FAILED/CANCELLED) already released
            # the agent inside _on_applied_event's FAILED/CANCELLED branch.
            pass

    async def _on_applied_event(self, state: CallState, mode: str, metrics: Metrics, ctx: _CallCtx) -> None:
        if state in (CallState.INITIATED, CallState.RINGING):
            # Deliberately triggered by EITHER event, not just INITIATED.
            # A chaotic provider can deliver RINGING before INITIATED (see
            # provider_b.py's reorder_rate) - when that happens, the call
            # state machine correctly applies RINGING and then ignores the
            # late INITIATED as stale (lower rank than the call's current
            # state), which means _on_applied_event would otherwise never
            # see an INITIATED event for this call at all. Gating the
            # agent's RESERVED->DIALING move on "whichever of these two
            # fires first" instead of "specifically INITIATED" makes it
            # order-independent; `dialing_confirmed` makes it idempotent so
            # the second (still-applied) event of the pair is a no-op.
            if not ctx.dialing_confirmed:
                ctx.dialing_confirmed = True
                metrics.calls_initiated += 1
                if mode == "progressive":
                    await ctx.cas(self.store, AgentState.DIALING)

        elif state == CallState.ANSWERED:
            ctx.answered = True
            metrics.record_call_answered(True)
            if mode == "predictive":
                agent = await reserve_any_available_agent(self.store)
                if agent is None:
                    # The core predictive-dialing risk: a borrower answered
                    # and there is no agent to hand off to. This is exactly
                    # the "abandoned connected call" compliance scenario the
                    # brief warns about - it must be visible in metrics, not
                    # silently swallowed.
                    metrics.calls_abandoned += 1
                    metrics.record_abandon_outcome(True)
                    return
                await ctx.bind(self.store, agent)
                await ctx.cas(self.store, AgentState.DIALING)
            else:
                metrics.record_abandon_outcome(False)

        elif state == CallState.CONNECTED:
            metrics.calls_connected += 1
            if mode == "predictive":
                metrics.record_abandon_outcome(False)
            await ctx.cas(self.store, AgentState.CONNECTED)

        elif state == CallState.COMPLETED:
            metrics.calls_completed += 1
            if ctx.agent_id:
                agent_id = ctx.agent_id
                await ctx.cas(self.store, AgentState.WRAP_UP)
                await asyncio.sleep(self.wrap_seconds * self.time_scale)
                if ctx.agent_id:  # could have been dropped by a concurrent conflict
                    self.store.record_talk_time(agent_id, self.wrap_seconds)
                    await ctx.cas(self.store, AgentState.AVAILABLE)

        elif state in (CallState.FAILED, CallState.CANCELLED):
            metrics.calls_failed += 1
            if not ctx.answered:
                metrics.record_call_answered(False)
            if ctx.agent_id:
                await release_agent_if_active(self.store, ctx.agent_id)
                ctx.agent_id = None
