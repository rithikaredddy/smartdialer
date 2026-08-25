import asyncio

from smartdialer.call_allocator import CallAllocator
from smartdialer.metrics import Metrics
from smartdialer.models import Agent, AgentState, Borrower, CallState
from smartdialer.providers.provider_a import ProviderA
from smartdialer.providers.provider_b import ProviderB
from smartdialer.store import InMemoryStore


def _setup(num_agents: int, num_borrowers: int) -> InMemoryStore:
    store = InMemoryStore()
    for i in range(num_agents):
        store.add_agent(Agent(agent_id=f"agent-{i}", state=AgentState.AVAILABLE))
    for i in range(num_borrowers):
        store.add_borrower(Borrower(borrower_id=f"b-{i}", phone="9000000000", campaign_id="camp"))
    return store


class TestProgressiveMode:
    async def test_never_dials_more_than_available_agents_worth(self):
        """Progressive mode reserves the agent BEFORE dialing, so it is
        structurally incapable of overdialing - there is no borrower call
        placed without an agent already held for it."""
        store = _setup(num_agents=3, num_borrowers=10)
        provider = ProviderA(time_scale=0.02, setup_failure_rate=0.0, seed=1)
        metrics = Metrics()
        allocator = CallAllocator(store, {"A": provider}, time_scale=0.02, setup_timeout_seconds=6.0, wrap_seconds=1.0)

        tasks = allocator.launch_batch("camp", 5, "progressive", "A", answer_probability=0.5, avg_talk_seconds=10.0, metrics=metrics)
        await asyncio.gather(*tasks)

        # Only 3 agents existed; the 2 extra requested calls must have found
        # no agent and been cancelled rather than dialing anyway.
        calls = store.list_calls()
        assert len(calls) == 5
        cancelled = [c for c in calls if c.state == CallState.CANCELLED]
        assert len(cancelled) == 2

    async def test_agents_return_to_available_after_call_completes(self):
        store = _setup(num_agents=2, num_borrowers=2)
        provider = ProviderA(time_scale=0.02, setup_failure_rate=0.0, seed=2)
        metrics = Metrics()
        allocator = CallAllocator(store, {"A": provider}, time_scale=0.02, setup_timeout_seconds=6.0, wrap_seconds=1.0)

        tasks = allocator.launch_batch("camp", 2, "progressive", "A", answer_probability=1.0, avg_talk_seconds=5.0, metrics=metrics)
        await asyncio.gather(*tasks)

        assert all(a.state == AgentState.AVAILABLE for a in store.list_agents())
        assert metrics.calls_completed == 2


class TestPredictiveMode:
    async def test_abandoned_call_recorded_when_no_agent_at_answer_time(self):
        """The core predictive-dialing risk: more calls than agents, high
        answer probability -> at least one ANSWERED call must find no agent
        available and be recorded as abandoned, not silently dropped."""
        store = _setup(num_agents=1, num_borrowers=6)
        provider = ProviderA(time_scale=0.02, setup_failure_rate=0.0, seed=3)
        metrics = Metrics()
        allocator = CallAllocator(store, {"A": provider}, time_scale=0.02, setup_timeout_seconds=6.0, wrap_seconds=1.0)

        tasks = allocator.launch_batch("camp", 6, "predictive", "A", answer_probability=1.0, avg_talk_seconds=5.0, metrics=metrics)
        await asyncio.gather(*tasks)

        assert metrics.calls_abandoned >= 1

    async def test_predictive_agent_id_persisted_on_call_record(self):
        """Regression guard: predictive mode binds the agent at ANSWERED
        time, not up front - the Call record must still end up with
        agent_id set so anything reading the store (metrics, reconciliation)
        can see the binding."""
        store = _setup(num_agents=3, num_borrowers=3)
        provider = ProviderA(time_scale=0.02, setup_failure_rate=0.0, seed=4)
        metrics = Metrics()
        allocator = CallAllocator(store, {"A": provider}, time_scale=0.02, setup_timeout_seconds=6.0, wrap_seconds=1.0)

        tasks = allocator.launch_batch("camp", 3, "predictive", "A", answer_probability=1.0, avg_talk_seconds=5.0, metrics=metrics)
        await asyncio.gather(*tasks)

        answered_calls = [c for c in store.list_calls() if c.answered_at is not None]
        assert answered_calls
        assert all(c.agent_id is not None for c in answered_calls)


class TestWatchdogTimeout:
    async def test_silent_provider_hang_is_failed_by_watchdog(self):
        store = _setup(num_agents=2, num_borrowers=2)
        provider = ProviderB(time_scale=0.02, timeout_rate=1.0, setup_failure_rate=0.0, duplicate_rate=0.0, reorder_rate=0.0, seed=5)
        metrics = Metrics()
        allocator = CallAllocator(store, {"B": provider}, time_scale=0.02, setup_timeout_seconds=1.0, wrap_seconds=1.0)

        tasks = allocator.launch_batch("camp", 2, "progressive", "B", answer_probability=0.5, avg_talk_seconds=10.0, metrics=metrics)
        await asyncio.gather(*tasks)

        assert metrics.calls_failed == 2
        assert all(a.state == AgentState.AVAILABLE for a in store.list_agents())


class TestProviderBChaos:
    async def test_survives_duplicate_and_reordered_events_without_crashing(self):
        """Stress the dialer against Provider B's chaos (duplicates,
        reordering) across many concurrent calls - nothing should raise, and
        every agent must end up released."""
        store = _setup(num_agents=6, num_borrowers=25)
        provider = ProviderB(time_scale=0.02, seed=6)
        metrics = Metrics()
        allocator = CallAllocator(store, {"B": provider}, time_scale=0.02, setup_timeout_seconds=6.0, wrap_seconds=1.0)

        tasks = allocator.launch_batch("camp", 25, "progressive", "B", answer_probability=0.5, avg_talk_seconds=5.0, metrics=metrics)
        results = await asyncio.gather(*tasks, return_exceptions=True)

        assert all(not isinstance(r, Exception) for r in results)
        assert all(a.state == AgentState.AVAILABLE for a in store.list_agents())
        assert metrics.calls_initiated + metrics.calls_failed >= 25 - 6  # allow for exhausted-agent cancels
