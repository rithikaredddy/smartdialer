import asyncio

from smartdialer.models import CallState
from smartdialer.providers.provider_a import ProviderA
from smartdialer.providers.provider_b import ProviderB


async def _collect_events(provider, call_id="c1", answer_probability=1.0, avg_talk_seconds=1.0):
    events = []

    async def emit(ev):
        events.append(ev)

    await provider.place_call(call_id, "+91-1234567890", emit, answer_probability=answer_probability, avg_talk_seconds=avg_talk_seconds)
    return events


class TestProviderA:
    async def test_full_answered_lifecycle_emits_in_order(self):
        provider = ProviderA(time_scale=0.01, setup_failure_rate=0.0, seed=1)
        events = await _collect_events(provider, answer_probability=1.0)
        states = [e.state for e in events]
        assert states == [
            CallState.INITIATED,
            CallState.RINGING,
            CallState.ANSWERED,
            CallState.CONNECTED,
            CallState.COMPLETED,
        ]

    async def test_no_answer_emits_failed_after_ringing(self):
        provider = ProviderA(time_scale=0.01, setup_failure_rate=0.0, seed=2)
        events = await _collect_events(provider, answer_probability=0.0)
        states = [e.state for e in events]
        assert states[-1] == CallState.FAILED
        assert CallState.ANSWERED not in states

    async def test_health_score_starts_at_one_and_stays_bounded(self):
        provider = ProviderA(time_scale=0.01, seed=3)
        assert provider.health() == 1.0
        await _collect_events(provider, answer_probability=1.0)
        assert 0.0 <= provider.health() <= 1.0

    async def test_events_have_unique_ids_per_call(self):
        provider = ProviderA(time_scale=0.01, setup_failure_rate=0.0, seed=4)
        events = await _collect_events(provider, answer_probability=1.0)
        ids = [e.event_id for e in events]
        assert len(ids) == len(set(ids))


class TestProviderB:
    async def test_many_calls_only_never_raises(self):
        """Provider B is deliberately chaotic (timeouts, duplicates,
        reordering) - none of that chaos should ever surface as a raised
        exception; it must all come through as ordinary (possibly
        duplicate/reordered) events."""
        provider = ProviderB(time_scale=0.01, seed=5)
        for i in range(30):
            await _collect_events(provider, call_id=f"c{i}", answer_probability=0.5, avg_talk_seconds=0.5)
        stats = provider.recent_stats()
        assert stats["total_calls"] == 30

    async def test_timeout_rate_one_means_zero_events_emitted(self):
        provider = ProviderB(time_scale=0.01, timeout_rate=1.0, setup_failure_rate=0.0, seed=6)
        events = await _collect_events(provider)
        assert events == []

    async def test_duplicate_and_reorder_flags_are_observable_in_stats(self):
        provider = ProviderB(time_scale=0.01, timeout_rate=0.0, setup_failure_rate=0.0, duplicate_rate=1.0, reorder_rate=1.0, seed=7)
        await _collect_events(provider, answer_probability=1.0, avg_talk_seconds=0.1)
        stats = provider.recent_stats()
        assert stats["total_duplicate_events"] > 0
        assert stats["total_out_of_order_events"] > 0
