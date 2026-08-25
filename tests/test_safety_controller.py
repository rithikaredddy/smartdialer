from smartdialer.pacing.base import PacingRequest
from smartdialer.safety_controller import SafetyController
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


class TestSafetyControllerCeiling:
    def test_approves_request_within_ceiling(self):
        controller = SafetyController()
        req = PacingRequest(requested_calls=3, mode="progressive", reason="test")
        decision = controller.review(req, _snap(available_agents=10))
        assert decision.action == "approved"
        assert decision.approved_calls == 3

    def test_progressive_ceiling_is_exactly_available_agents(self):
        controller = SafetyController()
        req = PacingRequest(requested_calls=999, mode="progressive", reason="test")
        decision = controller.review(req, _snap(available_agents=6))
        assert decision.approved_calls == 6
        assert decision.action == "reduced"

    def test_predictive_request_over_ceiling_is_reduced(self):
        controller = SafetyController()
        req = PacingRequest(requested_calls=500, mode="predictive", reason="test")
        decision = controller.review(req, _snap(available_agents=5, connected_agents=0, calls_ringing=0))
        assert decision.approved_calls < 500
        assert decision.action == "reduced"

    def test_zero_headroom_rejects_all(self):
        controller = SafetyController()
        req = PacingRequest(requested_calls=10, mode="predictive", reason="test")
        decision = controller.review(
            req, _snap(available_agents=0, connected_agents=0, calls_ringing=100, rolling_answer_rate=0.9)
        )
        assert decision.approved_calls == 0
        assert decision.action == "rejected"


class TestSafetyControllerCircuitBreakers:
    def test_abandon_rate_breaker_forces_progressive_equivalent_cap(self):
        """Circuit breaker 1: once abandonment exceeds the breaker, predictive
        math is not trusted at all this tick, regardless of what pacing
        requested."""
        controller = SafetyController(abandon_rate_breaker=0.03)
        req = PacingRequest(requested_calls=50, mode="predictive", reason="test")
        decision = controller.review(req, _snap(available_agents=7, recent_abandon_rate=0.10))
        assert decision.action == "fallback_progressive"
        assert decision.approved_calls == 7  # capped at available agents, not requested_calls

    def test_abandon_rate_below_breaker_does_not_trigger(self):
        controller = SafetyController(abandon_rate_breaker=0.03)
        req = PacingRequest(requested_calls=5, mode="predictive", reason="test")
        decision = controller.review(req, _snap(available_agents=10, recent_abandon_rate=0.01))
        assert decision.action != "fallback_progressive"

    def test_provider_health_floor_throttles_hard(self):
        """Circuit breaker 2: unhealthy provider throttles independently of
        the pacing engine's own provider_health discount, since that
        discount could itself be based on stale data."""
        controller = SafetyController(provider_health_floor=0.5)
        req = PacingRequest(requested_calls=20, mode="progressive", reason="test")
        decision = controller.review(req, _snap(available_agents=10, provider_health=0.2))
        assert decision.approved_calls <= 5  # available_agents // 2
        assert decision.action in ("reduced", "rejected")

    def test_provider_health_floor_can_reject_entirely(self):
        controller = SafetyController(provider_health_floor=0.5)
        req = PacingRequest(requested_calls=1, mode="progressive", reason="test")
        decision = controller.review(req, _snap(available_agents=0, provider_health=0.1))
        assert decision.action == "rejected"
        assert decision.approved_calls == 0

    def test_ceiling_is_independent_of_pacing_engines_own_math(self):
        """Even if the pacing engine's requested_calls is absurdly high
        (bug or malicious), the controller's own recomputed ceiling caps it -
        it never trusts request.requested_calls as ground truth for capacity."""
        controller = SafetyController()
        req = PacingRequest(requested_calls=10_000, mode="predictive", reason="a hostile or buggy pacer")
        decision = controller.review(req, _snap(available_agents=5, connected_agents=0, calls_ringing=0))
        assert decision.approved_calls < 10_000
