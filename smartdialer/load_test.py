"""Basic load test: measures how core operations scale as agent-pool size
grows from 100 -> 1,000 -> 10,000, to ground the "what breaks first at
scale" analysis in docs/ARCHITECTURE.md in real measured numbers instead of
guesses.

This runs entirely against the in-memory store in a single process - it is
not a claim that one process can literally run 10,000 live concurrent calls
end to end. It isolates and times the operations whose cost scales with
agent-pool size regardless of how many calls are actually in flight:

    1. build_snapshot() - an O(n) full scan of every agent (and every call)
       on every single pacing tick. This is the first thing that gets
       measurably slower as the pool grows, and it runs once per tick no
       matter how idle the campaign is.
    2. unclaimed_borrower_ids() / available_agent_ids() - the O(n) list
       scans that `claim_any_borrower` / `reserve_any_available_agent`
       re-run on every retry. Individually cheap even at 100k items (low
       single-digit ms), but every concurrent worker retries this scan
       independently under contention, so the real cost is
       (concurrent workers) x (retries) x (this per-call cost) - a
       multiplicative blowup that a raw per-call number alone would hide.
       We measure the per-call cost directly here and reason about the
       multiplier separately, rather than actually running 10,000
       concurrent retrying workers, which would take minutes for a number
       we can already predict from the isolated cost.
    3. Concurrent CAS reservation under contention - many workers racing
       `rng.choice` over the shrinking `available_agent_ids()` list. As the
       pool depletes relative to demand, an increasing fraction of random
       picks land on an agent another worker already reserved a moment ago,
       so `cas_transition_agent` throws ConcurrencyConflict more often and
       `reserve_any_available_agent` burns retries - a real, measurable
       cost of the optimistic-concurrency approach under high contention.
       This is capped at a fixed worker/attempt count independent of
       num_agents (see `_time_concurrent_reservations`) so the test
       completes quickly even at n=10,000; the point of this measurement is
       contention behavior, not raw throughput at scale.

Run directly: `python -m smartdialer.load_test`
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass

from smartdialer.call_allocator import CallAllocator
from smartdialer.campaign import Campaign, CampaignConfig
from smartdialer.metrics import Metrics
from smartdialer.models import Agent, AgentState, Borrower
from smartdialer.pacing.progressive import ProgressivePacer
from smartdialer.providers.provider_a import ProviderA
from smartdialer.safety_controller import SafetyController
from smartdialer.store import InMemoryStore
from smartdialer.worker import run_concurrent_worker_demo


@dataclass
class LoadTestResult:
    num_agents: int
    snapshot_ms_per_call: float
    unclaimed_borrower_scan_ms: float
    available_agent_scan_ms: float
    reservation_workers: int
    reservation_wall_seconds: float
    reservations_completed: int
    reservations_per_second: float


def _store_with_agents(n: int, borrowers: int = 0) -> InMemoryStore:
    store = InMemoryStore()
    for i in range(n):
        store.add_agent(Agent(agent_id=f"agent-{i}", state=AgentState.AVAILABLE))
    for i in range(borrowers):
        store.add_borrower(Borrower(borrower_id=f"b-{i}", phone="9000000000", campaign_id="load"))
    return store


def _campaign_for(store: InMemoryStore) -> Campaign:
    provider = ProviderA(time_scale=0.0005)
    metrics = Metrics()
    allocator = CallAllocator(store, {"A": provider}, time_scale=0.0005, wrap_seconds=0.5)
    config = CampaignConfig(campaign_id="load", provider_name="A")
    return Campaign(config, store, {"A": provider}, ProgressivePacer(), SafetyController(), allocator, metrics)


async def _time_snapshot(num_agents: int, samples: int = 30) -> float:
    store = _store_with_agents(num_agents)
    campaign = _campaign_for(store)
    start = time.perf_counter()
    for _ in range(samples):
        campaign.build_snapshot()
    elapsed = time.perf_counter() - start
    return (elapsed / samples) * 1000.0


async def _time_scans(num_agents: int, samples: int = 200) -> tuple[float, float]:
    """Isolated per-call cost of the two O(n) scans that every retry inside
    claim_any_borrower / reserve_any_available_agent re-runs. Kept separate
    from an actual concurrent-retry run because that multiplicative cost
    (workers x retries x this number) is minutes-long at n=10,000 for no
    additional insight - the per-call cost here plus the multiplier is
    already the whole story."""
    borrowers = num_agents * 20
    store = _store_with_agents(num_agents, borrowers=borrowers)

    start = time.perf_counter()
    for _ in range(samples):
        store.unclaimed_borrower_ids()
    borrower_scan_ms = ((time.perf_counter() - start) / samples) * 1000.0

    start = time.perf_counter()
    for _ in range(samples):
        store.available_agent_ids()
    agent_scan_ms = ((time.perf_counter() - start) / samples) * 1000.0

    return borrower_scan_ms, agent_scan_ms


async def _time_concurrent_reservations(num_agents: int, num_workers: int, attempts_per_worker: int):
    store = _store_with_agents(num_agents, borrowers=num_agents * 5)
    start = time.perf_counter()
    result = await run_concurrent_worker_demo(store, num_workers=num_workers, attempts_per_worker=attempts_per_worker)
    elapsed = time.perf_counter() - start
    assert result.is_safe, "correctness violated under load - this would be the real headline finding, not a perf number"
    return elapsed, result.total_agents_reserved


async def run_load_test(agent_counts: tuple[int, ...] = (100, 1_000, 10_000)) -> list[LoadTestResult]:
    results = []
    for n in agent_counts:
        snapshot_ms = await _time_snapshot(n)
        borrower_scan_ms, agent_scan_ms = await _time_scans(n)

        # Capped independently of num_agents: the point of this measurement
        # is CAS-contention behavior (retry rate as the pool depletes), not
        # raw throughput at scale, so growing worker count with num_agents
        # buys no extra insight and costs minutes at n=10,000.
        num_workers = min(200, n)
        elapsed, reserved = await _time_concurrent_reservations(n, num_workers, attempts_per_worker=2)

        results.append(
            LoadTestResult(
                num_agents=n,
                snapshot_ms_per_call=snapshot_ms,
                unclaimed_borrower_scan_ms=borrower_scan_ms,
                available_agent_scan_ms=agent_scan_ms,
                reservation_workers=num_workers,
                reservation_wall_seconds=elapsed,
                reservations_completed=reserved,
                reservations_per_second=reserved / elapsed if elapsed > 0 else 0.0,
            )
        )
    return results


def format_load_report(results: list[LoadTestResult]) -> str:
    header = (
        f"{'agents':>8}{'snapshot(ms)':>15}{'borrow_scan(ms)':>17}{'agent_scan(ms)':>16}"
        f"{'workers':>10}{'reserved':>10}{'wall(s)':>10}{'reserv/s':>11}"
    )
    lines = [header, "-" * len(header)]
    for r in results:
        lines.append(
            f"{r.num_agents:>8}{r.snapshot_ms_per_call:>15.3f}{r.unclaimed_borrower_scan_ms:>17.3f}"
            f"{r.available_agent_scan_ms:>16.3f}{r.reservation_workers:>10}{r.reservations_completed:>10}"
            f"{r.reservation_wall_seconds:>10.3f}{r.reservations_per_second:>11.1f}"
        )
    return "\n".join(lines)


def _main() -> None:
    results = asyncio.run(run_load_test())
    print(format_load_report(results))


if __name__ == "__main__":
    _main()
