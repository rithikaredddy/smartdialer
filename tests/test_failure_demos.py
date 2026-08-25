"""Runs each of the five required failure-case demonstrations as an actual
pytest assertion, not just a printed report - see smartdialer/failure_demos.py
for the full scenario write-ups."""
from smartdialer.failure_demos import (
    demo_duplicate_events,
    demo_out_of_order_events,
    demo_provider_outage,
    demo_sudden_agent_drop,
    demo_worker_crash_recovery,
)


async def test_worker_crash_mid_call_recovery():
    result = await demo_worker_crash_recovery()
    assert result.passed, result.detail


async def test_provider_total_outage():
    result = await demo_provider_outage()
    assert result.passed, result.detail


async def test_sudden_agent_drop_mid_call():
    result = await demo_sudden_agent_drop()
    assert result.passed, result.detail


def test_duplicate_event_id_is_noop():
    result = demo_duplicate_events()
    assert result.passed, result.detail


def test_out_of_order_delivery():
    result = demo_out_of_order_events()
    assert result.passed, result.detail
