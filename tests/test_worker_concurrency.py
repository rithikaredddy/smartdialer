from smartdialer.models import Agent, AgentState, Borrower
from smartdialer.store import InMemoryStore
from smartdialer.worker import run_concurrent_worker_demo


async def test_many_concurrent_workers_never_double_allocate():
    """The runnable proof for the assignment's headline concurrency
    question: N distributed-worker stand-ins race for the same shared pool
    of agents and borrowers. No two workers may ever walk away with the
    same agent or the same borrower."""
    store = InMemoryStore()
    for i in range(15):
        store.add_agent(Agent(agent_id=f"a{i}", state=AgentState.AVAILABLE))
    for i in range(300):
        store.add_borrower(Borrower(borrower_id=f"b{i}", phone="123", campaign_id="c"))

    result = await run_concurrent_worker_demo(store, num_workers=25, attempts_per_worker=6)

    assert result.is_safe
    assert result.duplicate_agent_reservations == []
    assert result.duplicate_borrower_claims == []
    assert result.total_agents_reserved == 15  # exactly the pool size, no more
    assert result.total_borrowers_claimed == 25 * 6  # every attempt found a fresh borrower


async def test_agent_pool_smaller_than_demand_still_stays_safe():
    store = InMemoryStore()
    for i in range(2):
        store.add_agent(Agent(agent_id=f"a{i}", state=AgentState.AVAILABLE))
    for i in range(50):
        store.add_borrower(Borrower(borrower_id=f"b{i}", phone="123", campaign_id="c"))

    result = await run_concurrent_worker_demo(store, num_workers=20, attempts_per_worker=3)

    assert result.is_safe
    assert result.total_agents_reserved == 2
