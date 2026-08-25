"""The Safety Controller is the sole authority allowed to authorize dials.

Architectural guarantee against bypass: `PacingRequest` (see pacing/base.py)
is a plain dataclass with exactly two fields the controller reads
(`requested_calls`, `mode`) and a `reason` string for logs. It carries no
handle to this class, no config flag, nothing that could disable a check.
The only way pacing output reaches the telecom provider is by being passed
through `SafetyController.review()` first (enforced by campaign.py's tick
loop, which never calls the allocator directly with a PacingRequest). A
predictive algorithm that wanted to "just place the call" would have to be
handed a reference to the allocator and the provider directly - which it
never is.

The controller also does not trust the pacing engine's internal math. It
recomputes its own capacity ceiling from the same CampaignSnapshot pacing
saw, so even a pacing engine with a bug (or a hostile one) cannot talk its
way past the ceiling by lying about its own headroom calculation.
"""
from __future__ import annotations

from dataclasses import dataclass

from smartdialer.pacing.base import PacingRequest
from smartdialer.snapshot import CampaignSnapshot


@dataclass
class SafetyDecision:
    approved_calls: int
    action: str  # "approved" | "reduced" | "rejected" | "fallback_progressive"
    reason: str


class SafetyController:
    def __init__(
        self,
        abandon_rate_breaker: float = 0.03,
        provider_health_floor: float = 0.5,
        capacity_buffer: float = 0.0,
    ):
        self.abandon_rate_breaker = abandon_rate_breaker
        self.provider_health_floor = provider_health_floor
        self.capacity_buffer = capacity_buffer

    def _independent_ceiling(self, request: PacingRequest, snap: CampaignSnapshot) -> tuple[float, float]:
        """Recompute capacity headroom from scratch (does not read anything
        the pacing engine computed). Returns (ceiling_calls, headroom)."""
        answer_rate = max(snap.rolling_answer_rate, 0.05)
        frac_free = min(1.0, snap.horizon_seconds / max(snap.avg_talk_seconds, 1.0))
        agents_freeing_soon = snap.connected_agents * frac_free
        capacity = snap.available_agents + agents_freeing_soon
        inflight_future_load = snap.calls_ringing * answer_rate
        headroom = max(0.0, capacity - inflight_future_load - self.capacity_buffer)

        if request.mode == "progressive":
            # Progressive never overdials by definition - the ceiling is
            # simply the agent count, independent of answer-rate math.
            return float(snap.available_agents), headroom
        return headroom / answer_rate, headroom

    def review(self, request: PacingRequest, snap: CampaignSnapshot) -> SafetyDecision:
        # Circuit breaker 1: abandonment is a compliance risk, not just a
        # UX one. If we're already abandoning connected calls, refuse to
        # trust predictive math at all this tick - fall back to a strictly
        # progressive-equivalent cap regardless of what was requested.
        if snap.recent_abandon_rate > self.abandon_rate_breaker:
            approved = min(request.requested_calls, snap.available_agents)
            return SafetyDecision(
                approved,
                "fallback_progressive",
                f"recent_abandon_rate={snap.recent_abandon_rate:.1%} exceeds breaker "
                f"{self.abandon_rate_breaker:.1%} - forcing progressive-equivalent cap "
                f"({snap.available_agents} agents) regardless of pacing engine mode",
            )

        # Circuit breaker 2: provider is unhealthy. Throttle hard rather
        # than trust any pacing output, since pacing's own provider_health
        # discount could itself be based on stale data.
        if snap.provider_health < self.provider_health_floor:
            approved = min(request.requested_calls, max(0, snap.available_agents // 2))
            action = "rejected" if approved == 0 else "reduced"
            return SafetyDecision(
                approved,
                action,
                f"provider_health={snap.provider_health:.2f} below floor "
                f"{self.provider_health_floor} - throttling to {approved} calls",
            )

        ceiling, headroom = self._independent_ceiling(request, snap)
        approved = int(max(0, min(request.requested_calls, ceiling)))

        if approved <= 0 and request.requested_calls > 0:
            return SafetyDecision(0, "rejected", f"no capacity headroom ({headroom:.1f}) - rejecting all {request.requested_calls} requested")
        if approved < request.requested_calls:
            return SafetyDecision(
                approved,
                "reduced",
                f"requested={request.requested_calls} exceeds independently computed ceiling "
                f"{ceiling:.1f} (headroom={headroom:.1f}) - reduced to {approved}",
            )
        return SafetyDecision(approved, "approved", f"requested={request.requested_calls} within ceiling {ceiling:.1f} - approved as-is")
