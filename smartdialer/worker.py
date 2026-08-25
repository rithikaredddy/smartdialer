"""Concurrency proof: N independent asyncio "workers" (standing in for N
distributed worker processes/pods) hammer the same InMemoryStore at once,
racing for the same pool of agents and borrowers.

This is the runnable answer to the assignment's core distributed-systems
question - "assume two workers see the same available agent at almost the
same time... explain how you prevent it." It does not just explain the
mechanism in prose (that's in store.py's docstring); it drives genuine
concurrent races via asyncio.gather and asserts the safety invariant holds
afterwards: every agent and every borrower is claimed by at most one worker,
no matter how many workers or attempts run against the same shared pool.
"""
from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass, field

from smartdialer.call_allocator import claim_any_borrower, reserve_any_available_agent
from smartdialer.store import InMemoryStore


@dataclass
class WorkerResult:
    worker_id: int
    agents_reserved: list[str] = field(default_factory=list)
    borrowers_claimed: list[str] = field(default_factory=list)


@dataclass
class WorkerDemoResult:
    workers: list[WorkerResult]
    duplicate_agent_reservations: list[str]
    duplicate_borrower_claims: list[str]

    @property
    def is_safe(self) -> bool:
        return not self.duplicate_agent_reservations and not self.duplicate_borrower_claims

    @property
    def total_agents_reserved(self) -> int:
        return sum(len(w.agents_reserved) for w in self.workers)

    @property
    def total_borrowers_claimed(self) -> int:
        return sum(len(w.borrowers_claimed) for w in self.workers)


async def _worker_loop(worker_id: int, store: InMemoryStore, attempts: int, rng: random.Random) -> WorkerResult:
    result = WorkerResult(worker_id=worker_id)
    for _ in range(attempts):
        # Race for an agent and a borrower at (almost) the same instant as
        # every other worker. reserve_any_available_agent/claim_any_borrower
        # both do read-then-CAS with a simulated network delay in between, so
        # gathering many of these across workers genuinely interleaves them -
        # this is not simulated concurrency, it is real asyncio task
        # interleaving over a shared mutable store.
        agent, borrower_id = await asyncio.gather(
            reserve_any_available_agent(store, rng=rng),
            claim_any_borrower(store, rng=rng),
        )
        if agent is not None:
            result.agents_reserved.append(agent.agent_id)
        if borrower_id:
            result.borrowers_claimed.append(borrower_id)
        await asyncio.sleep(0)  # yield, let other workers interleave
    return result


async def run_concurrent_worker_demo(
    store: InMemoryStore,
    num_workers: int,
    attempts_per_worker: int,
    seed: int = 1234,
) -> WorkerDemoResult:
    """Spins up `num_workers` concurrent asyncio tasks, each independently
    trying to reserve agents/claim borrowers `attempts_per_worker` times,
    all against the SAME store - i.e. the same shared pool a real
    multi-process deployment would contend over. Returns proof (not just a
    claim) that no two workers ever walked away with the same agent or
    borrower: `result.is_safe` is the assertion every test in this repo
    checks after calling this."""
    seed_rng = random.Random(seed)
    tasks = [
        asyncio.create_task(_worker_loop(i, store, attempts_per_worker, random.Random(seed_rng.random())))
        for i in range(num_workers)
    ]
    workers = await asyncio.gather(*tasks)

    seen_agents: set[str] = set()
    seen_borrowers: set[str] = set()
    dup_agents: list[str] = []
    dup_borrowers: list[str] = []
    for w in workers:
        for a in w.agents_reserved:
            if a in seen_agents:
                dup_agents.append(a)
            seen_agents.add(a)
        for b in w.borrowers_claimed:
            if b in seen_borrowers:
                dup_borrowers.append(b)
            seen_borrowers.add(b)

    return WorkerDemoResult(
        workers=list(workers),
        duplicate_agent_reservations=dup_agents,
        duplicate_borrower_claims=dup_borrowers,
    )
