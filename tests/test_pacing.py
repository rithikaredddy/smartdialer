from smartdialer.pacing.predictive import PredictivePacer
from smartdialer.pacing.progressive import ProgressivePacer
from smartdialer.snapshot import CampaignSnapshot


def _snap(**overrides) -> CampaignSnapshot:
    defaults = dict(
        available_agents=10,
        connected_agents=5,
        wrap_up_agents=0,
        calls_ringing=2,
        avg_talk_seconds=180.0,
        avg_wrap_seconds=8.0,
        horizon_seconds=30.0,
        rolling_answer_rate=0.3,
        provider_health=1.0,
        recent_abandon_rate=0.0,
    )
    defaults.update(overrides)
    return CampaignSnapshot(**defaults)


class TestProgressivePacer:
    def test_requests_exactly_one_call_per_available_agent(self):
        pacer = ProgressivePacer()
        req = pacer.decide(_snap(available_agents=7))
        assert req.requested_calls == 7
        assert req.mode == "progressive"

    def test_zero_available_agents_requests_zero(self):
        pacer = ProgressivePacer()
        req = pacer.decide(_snap(available_agents=0))
        assert req.requested_calls == 0


class TestPredictivePacer:
    def test_requested_is_never_negative(self):
        pacer = PredictivePacer()
        req = pacer.decide(_snap(available_agents=0, connected_agents=0, calls_ringing=50, rolling_answer_rate=0.9))
        assert req.requested_calls >= 0

    def test_low_answer_rate_is_floored_not_unbounded(self):
        """A model wrong in the dangerous direction (near-zero answer rate)
        must not be able to demand an unbounded number of dials - the floor
        exists specifically to cap this."""
        pacer = PredictivePacer(min_answer_rate_floor=0.05)
        req_zero = pacer.decide(_snap(rolling_answer_rate=0.0, available_agents=10))
        req_floor = pacer.decide(_snap(rolling_answer_rate=0.05, available_agents=10))
        assert req_zero.requested_calls == req_floor.requested_calls

    def test_requested_is_capped_by_overdial_ratio(self):
        pacer = PredictivePacer(overdial_cap_ratio=1.6)
        req = pacer.decide(_snap(available_agents=10, connected_agents=0, calls_ringing=0, rolling_answer_rate=0.05))
        assert req.requested_calls <= int(10 * 1.6)

    def test_more_available_agents_requests_more_calls(self):
        pacer = PredictivePacer()
        low = pacer.decide(_snap(available_agents=2))
        high = pacer.decide(_snap(available_agents=20))
        assert high.requested_calls > low.requested_calls

    def test_poor_provider_health_reduces_request(self):
        pacer = PredictivePacer()
        healthy = pacer.decide(_snap(provider_health=1.0))
        unhealthy = pacer.decide(_snap(provider_health=0.3))
        assert unhealthy.requested_calls < healthy.requested_calls

    def test_reason_string_is_populated_and_explainable(self):
        pacer = PredictivePacer()
        req = pacer.decide(_snap())
        assert "headroom=" in req.reason
        assert "answer_rate=" in req.reason
