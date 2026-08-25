"""In-memory repository with optimistic concurrency control (CAS).

Why optimistic concurrency instead of a lock?
----------------------------------------------
The assignment explicitly asks: "assume two workers see the same available
agent at almost the same time. Both must not be able to reserve that agent.
Explain how you prevent it." In a real multi-process/multi-machine deployment
there is no shared Python lock two workers could share - the only thing they
share is the database row. So the correctness mechanism has to be something
that survives being distributed: a version column and a conditional write
(`UPDATE agents SET state=?, version=version+1 WHERE id=? AND version=?`),
exactly what Postgres row versioning or Redis WATCH/MULTI give you for free.

This store implements that same predicate in memory, and - critically -
inserts a simulated network round-trip (`await asyncio.sleep(jitter)`)
between a caller's read and its write. That is what forces two concurrent
asyncio tasks to genuinely interleave on the same agent, the same way two
separate worker processes would genuinely interleave over the network. The
correctness therefore comes from the CAS predicate, not from Python's GIL or
cooperative scheduling - so the same code is safe if you swap this class for
a real Postgres/Redis-backed one without changing a single call site.
"""
from __future__ import annotations

import asyncio
import dataclasses
import random
import time
from typing import Optional

from smartdialer.models import (
    Agent,
    AgentState,
    Borrower,
    Call,
    CallState,
)
from smartdialer.state_machine import (
    InvalidAgentTransition,
    apply_call_event,
    validate_agent_transition,
)


class ConcurrencyConflict(Exception):
    """Raised when a CAS write loses the race - the caller should back off
    and try a different agent/borrower, exactly as it would on a DB 0-rows-
    updated result."""


class InMemoryStore:
    def __init__(self, network_jitter: tuple[float, float] = (0.0005, 0.004)):
        self._agents: dict[str, Agent] = {}
        self._calls: dict[str, Call] = {}
        self._borrowers: dict[str, Borrower] = {}
        self._borrower_claimed: dict[str, bool] = {}
        self._borrower_version: dict[str, int] = {}
        self._jitter = network_jitter

    # ------------------------------------------------------------------ #
    # Agents
    # ------------------------------------------------------------------ #
    def add_agent(self, agent: Agent) -> None:
        self._agents[agent.agent_id] = agent

    def get_agent(self, agent_id: str) -> Agent:
        """Cheap local read - a snapshot, not a lock. Mirrors reading a
        cached/replica copy of a DB row before attempting a write."""
        return dataclasses.replace(self._agents[agent_id])

    def list_agents(self) -> list[Agent]:
        return [dataclasses.replace(a) for a in self._agents.values()]

    def available_agent_ids(self) -> list[str]:
        return [a.agent_id for a in self._agents.values() if a.state == AgentState.AVAILABLE]

    async def _network_delay(self) -> None:
        await asyncio.sleep(random.uniform(*self._jitter))

    async def cas_transition_agent(
        self,
        agent_id: str,
        expected_version: int,
        target_state: AgentState,
        *,
        bind_call_id: Optional[str] = "__unset__",
    ) -> Agent:
        """The one and only way agent.state changes. Simulated network RTT
        happens BEFORE the compare-and-swap, so any two callers who read the
        same expected_version race for real."""
        await self._network_delay()
        current = self._agents.get(agent_id)
        if current is None:
            raise KeyError(f"unknown agent {agent_id}")
        if current.version != expected_version:
            raise ConcurrencyConflict(
                f"agent {agent_id}: version conflict (expected {expected_version}, actual {current.version})"
            )
        try:
            validate_agent_transition(current.state, target_state)
        except InvalidAgentTransition as exc:
            raise ConcurrencyConflict(str(exc)) from exc

        current.state = target_state
        current.version += 1
        current.updated_at = time.time()
        if bind_call_id != "__unset__":
            current.current_call_id = bind_call_id
        if target_state == AgentState.AVAILABLE:
            current.current_call_id = None
        return dataclasses.replace(current)

    def force_offline(self, agent_id: str) -> Agent:
        """Represents an agent disappearing (crash, logout, network loss).
        Deliberately NOT a CAS - reality doesn't wait for a version match
        when a laptop dies. Downstream code must treat OFFLINE as always
        possible from anywhere and reconcile the call, not the agent."""
        current = self._agents[agent_id]
        current.state = AgentState.OFFLINE
        current.version += 1
        current.updated_at = time.time()
        bound_call = current.current_call_id
        current.current_call_id = None
        return dataclasses.replace(current), bound_call

    def record_talk_time(self, agent_id: str, seconds: float) -> None:
        a = self._agents[agent_id]
        a.total_talk_seconds += seconds
        a.completed_calls += 1

    # ------------------------------------------------------------------ #
    # Borrowers (campaign target queue) - same CAS pattern as agents so two
    # workers can't dial the same borrower twice concurrently.
    # ------------------------------------------------------------------ #
    def add_borrower(self, borrower: Borrower) -> None:
        self._borrowers[borrower.borrower_id] = borrower
        self._borrower_claimed[borrower.borrower_id] = False
        self._borrower_version[borrower.borrower_id] = 0

    def unclaimed_borrower_ids(self) -> list[str]:
        return [bid for bid, claimed in self._borrower_claimed.items() if not claimed]

    async def cas_claim_borrower(self, borrower_id: str, expected_version: int) -> Borrower:
        await self._network_delay()
        if self._borrower_claimed[borrower_id] or self._borrower_version[borrower_id] != expected_version:
            raise ConcurrencyConflict(f"borrower {borrower_id} already claimed or stale version")
        self._borrower_claimed[borrower_id] = True
        self._borrower_version[borrower_id] += 1
        return dataclasses.replace(self._borrowers[borrower_id])

    # ------------------------------------------------------------------ #
    # Calls
    # ------------------------------------------------------------------ #
    def create_call(self, call: Call) -> Call:
        self._calls[call.call_id] = call
        return call

    def get_call(self, call_id: str) -> Call:
        return self._calls[call_id]

    def list_calls(self) -> list[Call]:
        return list(self._calls.values())

    def apply_call_event(self, call_id: str, event_id: str, target_state: CallState, at: Optional[float] = None):
        """Synchronous by design: no `await` occurs between read and mutate,
        so this is atomic under asyncio's single-threaded cooperative
        scheduler without needing an explicit lock. If this store were ever
        made multi-threaded, this method is the one place a lock would go."""
        call = self._calls[call_id]
        return apply_call_event(call, event_id, target_state, at if at is not None else time.time())
