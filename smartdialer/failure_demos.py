"""Runnable, assert-backed demonstrations of the five failure scenarios the
assignment explicitly asks for:

    1. Worker crash mid-call, with recovery reconciliation.
    2. Provider outage (every call silently hangs).
    3. Sudden agent drop (force_offline mid-call).
    4. Duplicate event delivery.
    5. Out-of-order event delivery.

Each function sets up the minimum state needed, injects the failure, and
asserts the system recovered/behaved correctly - these are executable proof
of the claims in the module docstrings elsewhere, not just prose. Run this
module directly (`python -m smartdialer.failure_demos`) to print a report;
each demo is also exercised individually in tests/test_failure_demos.py.
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass

from smartdialer.call_allocator import CallAllocator, reserve_any_available_agent
from smartdialer.metrics import Metrics
from smartdialer.models import Agent, AgentState, Borrower, Call, CallState, next_id
from smartdialer.providers.provider_a import ProviderA
from smartdialer.providers.provider_b import ProviderB
from smartdialer.recovery import reconcile_stuck_calls
from smartdialer.state_machine import apply_call_event
from smartdialer.store import InMemoryStore


@dataclass
class DemoResult:
    name: str
    passed: bool
    detail: str


def _store_with_agents(n: int) -> InMemoryStore:
    store = InMemoryStore()
    for i in range(n):
        store.add_agent(Agent(agent_id=f"agent-{i}", state=AgentState.AVAILABLE))
    return store


async def demo_worker_crash_recovery() -> DemoResult:
    """A worker reserves an agent, the call reaches ANSWERED, and then the
    worker process is killed - no code will ever apply CONNECTED/COMPLETED
    for this call again, and the agent is stuck DIALING forever unless
    something notices. A periodic reconciliation sweep must find the call
    (no event applied in the last N seconds, still non-terminal), force it
    to FAILED, and hand the agent back to AVAILABLE."""
    store = _store_with_agents(1)
    agent = await reserve_any_available_agent(store)
    assert agent is not None

    call = Call(call_id=next_id("call"), campaign_id="camp", borrower_id="b-1", provider_name="provider_a", agent_id=agent.agent_id)
    store.create_call(call)
    store.apply_call_event(call.call_id, "e1", CallState.INITIATED, time.time())
    await store.cas_transition_agent(agent.agent_id, agent.version, AgentState.DIALING)
    # Backdated 120s: stands in for "the worker crashed 2 minutes ago and
    # nothing has touched this call since."
    store.apply_call_event(call.call_id, "e2", CallState.ANSWERED, time.time() - 120)

    reconciled = await reconcile_stuck_calls(store, stale_after_seconds=30.0)

    final_call = store.get_call(call.call_id)
    final_agent = store.get_agent(agent.agent_id)
    ok = len(reconciled) == 1 and final_call.state == CallState.FAILED and final_agent.state == AgentState.AVAILABLE
    return DemoResult(
        "worker_crash_mid_call_recovery",
        ok,
        f"call ended {final_call.state.value}, agent ended {final_agent.state.value}, "
        f"reconciled_call_ids={[r.call_id for r in reconciled]}",
    )


async def demo_provider_outage() -> DemoResult:
    """The provider is completely down - every place_call silently hangs
    (Provider B's timeout_rate=1.0 path, no FAILED event ever sent). The
    allocator's own per-call watchdog must fail every call itself and
    release every agent, leaving nothing stuck even though the provider
    never told us anything went wrong."""
    store = _store_with_agents(5)
    provider = ProviderB(time_scale=0.02, timeout_rate=1.0, setup_failure_rate=0.0, duplicate_rate=0.0, reorder_rate=0.0, seed=7)
    metrics = Metrics()
    allocator = CallAllocator(store, {"B": provider}, time_scale=0.02, setup_timeout_seconds=1.0, wrap_seconds=2.0)
    for i in range(5):
        store.add_borrower(Borrower(borrower_id=f"bo-{i}", phone="123", campaign_id="camp"))

    tasks = allocator.launch_batch("camp", 5, "progressive", "B", answer_probability=0.4, avg_talk_seconds=60.0, metrics=metrics)
    await asyncio.gather(*tasks)

    agents = store.list_agents()
    ok = metrics.calls_failed == 5 and all(a.state == AgentState.AVAILABLE for a in agents)
    return DemoResult(
        "provider_total_outage",
        ok,
        f"calls_failed={metrics.calls_failed}/5, agent_states={[a.state.value for a in agents]}",
    )


async def demo_sudden_agent_drop() -> DemoResult:
    """An agent's laptop dies mid-call: force_offline (deliberately not a
    CAS - reality doesn't wait for a version match when hardware dies). The
    owning call task must not crash; _CallCtx.cas must catch the resulting
    ConcurrencyConflict, stop managing that agent, and let the call resolve
    on its own. The agent must stay OFFLINE, not get silently reset to
    AVAILABLE by code that no longer realizes it lost the agent."""
    store = _store_with_agents(3)
    provider = ProviderA(time_scale=0.02, setup_failure_rate=0.0, seed=3)
    metrics = Metrics()
    allocator = CallAllocator(store, {"A": provider}, time_scale=0.02, setup_timeout_seconds=6.0, wrap_seconds=2.0)
    store.add_borrower(Borrower(borrower_id="b-drop", phone="123", campaign_id="camp"))

    tasks = allocator.launch_batch("camp", 1, "progressive", "A", answer_probability=1.0, avg_talk_seconds=5.0, metrics=metrics)
    await asyncio.sleep(0.01)  # let it get partway (reserved/dialing) before dropping the agent

    dropped_agent_id = next(a.agent_id for a in store.list_agents() if a.state != AgentState.AVAILABLE)
    store.force_offline(dropped_agent_id)

    exc = None
    try:
        await asyncio.gather(*tasks)
    except Exception as e:
        exc = e

    final_agent = store.get_agent(dropped_agent_id)
    ok = exc is None and final_agent.state == AgentState.OFFLINE
    return DemoResult(
        "sudden_agent_drop_mid_call",
        ok,
        f"worker_task_raised={exc!r}, agent_final_state={final_agent.state.value} (must stay OFFLINE)",
    )


def demo_duplicate_events() -> DemoResult:
    """The provider redelivers the exact same event_id twice (a webhook
    retry). The second delivery must be a pure no-op - no double-counted
    state transition, no side effect run twice."""
    call = Call(call_id="call-dup", campaign_id="c", borrower_id="b", provider_name="provider_b")
    r1 = apply_call_event(call, "ev-answered", CallState.ANSWERED, time.time())
    r2 = apply_call_event(call, "ev-answered", CallState.ANSWERED, time.time())  # exact same event_id
    ok = r1.applied and not r2.applied and call.state == CallState.ANSWERED
    return DemoResult(
        "duplicate_event_id_is_noop",
        ok,
        f"first_applied={r1.applied}, second_applied={r2.applied}, final_state={call.state.value}",
    )


def demo_out_of_order_events() -> DemoResult:
    """The brief's own example: events land as COMPLETED, ANSWERED, RINGING
    (send order isn't receive order). Final state must be COMPLETED
    regardless of the scramble, and the late ANSWERED/RINGING must be
    ignored rather than move the call backwards or raise."""
    call = Call(call_id="call-ooo", campaign_id="c", borrower_id="b", provider_name="provider_b")
    r_completed = apply_call_event(call, "e-completed", CallState.COMPLETED, time.time())
    r_answered = apply_call_event(call, "e-answered", CallState.ANSWERED, time.time())
    r_ringing = apply_call_event(call, "e-ringing", CallState.RINGING, time.time())
    ok = r_completed.applied and not r_answered.applied and not r_ringing.applied and call.state == CallState.COMPLETED
    return DemoResult(
        "out_of_order_delivery_completed_first",
        ok,
        f"completed_applied={r_completed.applied}, late_answered_applied={r_answered.applied}, "
        f"late_ringing_applied={r_ringing.applied}, final_state={call.state.value}",
    )


async def run_all_demos() -> list[DemoResult]:
    return [
        await demo_worker_crash_recovery(),
        await demo_provider_outage(),
        await demo_sudden_agent_drop(),
        demo_duplicate_events(),
        demo_out_of_order_events(),
    ]


def _main() -> None:
    results = asyncio.run(run_all_demos())
    width = max(len(r.name) for r in results)
    all_ok = True
    for r in results:
        status = "PASS" if r.passed else "FAIL"
        all_ok = all_ok and r.passed
        print(f"[{status}] {r.name.ljust(width)}  {r.detail}")
    if not all_ok:
        raise SystemExit(1)


if __name__ == "__main__":
    _main()
