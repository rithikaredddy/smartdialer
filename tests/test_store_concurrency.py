import asyncio

import pytest

from smartdialer.models import Agent, AgentState, Borrower
from smartdialer.store import ConcurrencyConflict, InMemoryStore


def _store_with_agents(n: int) -> InMemoryStore:
    store = InMemoryStore()
    for i in range(n):
        store.add_agent(Agent(agent_id=f"agent-{i}", state=AgentState.AVAILABLE))
    return store


class TestCasTransitionAgent:
    async def test_valid_cas_succeeds_and_bumps_version(self):
        store = _store_with_agents(1)
        agent = store.get_agent("agent-0")
        updated = await store.cas_transition_agent("agent-0", agent.version, AgentState.RESERVED)
        assert updated.state == AgentState.RESERVED
        assert updated.version == agent.version + 1

    async def test_stale_version_raises_concurrency_conflict(self):
        store = _store_with_agents(1)
        agent = store.get_agent("agent-0")
        await store.cas_transition_agent("agent-0", agent.version, AgentState.RESERVED)
        with pytest.raises(ConcurrencyConflict):
            await store.cas_transition_agent("agent-0", agent.version, AgentState.RESERVED)  # stale version

    async def test_invalid_transition_raises_concurrency_conflict(self):
        store = _store_with_agents(1)
        agent = store.get_agent("agent-0")
        with pytest.raises(ConcurrencyConflict):
            await store.cas_transition_agent("agent-0", agent.version, AgentState.CONNECTED)  # not allowed direct

    async def test_two_workers_racing_for_same_agent_exactly_one_wins(self):
        """Direct answer to "two workers see the same available agent at
        almost the same time - both must not be able to reserve it."
        Both read the same version, both race into cas_transition_agent
        concurrently; exactly one must succeed."""
        store = _store_with_agents(1)
        agent = store.get_agent("agent-0")

        results = await asyncio.gather(
            store.cas_transition_agent("agent-0", agent.version, AgentState.RESERVED),
            store.cas_transition_agent("agent-0", agent.version, AgentState.RESERVED),
            return_exceptions=True,
        )
        successes = [r for r in results if not isinstance(r, Exception)]
        failures = [r for r in results if isinstance(r, Exception)]
        assert len(successes) == 1
        assert len(failures) == 1
        assert isinstance(failures[0], ConcurrencyConflict)

    async def test_force_offline_is_not_cas_and_always_succeeds(self):
        store = _store_with_agents(1)
        agent = store.get_agent("agent-0")
        await store.cas_transition_agent("agent-0", agent.version, AgentState.RESERVED)
        updated, bound_call = store.force_offline("agent-0")
        assert updated.state == AgentState.OFFLINE
        assert bound_call is None  # nothing was bound in this test

    async def test_reserve_any_available_agent_returns_none_when_pool_exhausted(self):
        from smartdialer.call_allocator import reserve_any_available_agent

        store = _store_with_agents(1)
        first = await reserve_any_available_agent(store)
        assert first is not None
        second = await reserve_any_available_agent(store)
        assert second is None


class TestBorrowerClaim:
    async def test_claim_succeeds_once(self):
        store = InMemoryStore()
        store.add_borrower(Borrower(borrower_id="b1", phone="123", campaign_id="camp"))
        claimed = await store.cas_claim_borrower("b1", 0)
        assert claimed.borrower_id == "b1"

    async def test_double_claim_raises_concurrency_conflict(self):
        store = InMemoryStore()
        store.add_borrower(Borrower(borrower_id="b1", phone="123", campaign_id="camp"))
        await store.cas_claim_borrower("b1", 0)
        with pytest.raises(ConcurrencyConflict):
            await store.cas_claim_borrower("b1", 0)

    async def test_two_workers_racing_for_same_borrower_exactly_one_wins(self):
        store = InMemoryStore()
        store.add_borrower(Borrower(borrower_id="b1", phone="123", campaign_id="camp"))
        results = await asyncio.gather(
            store.cas_claim_borrower("b1", 0),
            store.cas_claim_borrower("b1", 0),
            return_exceptions=True,
        )
        successes = [r for r in results if not isinstance(r, Exception)]
        assert len(successes) == 1
