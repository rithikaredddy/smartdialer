"""Predictive pacing: a transparent, rule-based dial-count estimator.

This is deliberately NOT a black box. The formula is:

    agents_freeing_soon   = connected_agents * min(1, horizon / avg_talk_seconds)
    capacity              = available_agents + agents_freeing_soon
    inflight_future_load  = calls_ringing * answer_rate      # calls already
                             dialing that we expect will still need an agent
    headroom              = max(0, capacity - inflight_future_load)
    raw_dials             = headroom / answer_rate           # invert answer
                             rate to get how many NEW dials produce that many
                             connects
    requested             = raw_dials * provider_health, capped at
                             available_agents * overdial_cap_ratio

Every term is one number the on-call engineer can look up. Answer rate is
floored (`min_answer_rate_floor`) so a model that is wrong in the dangerous
direction (predicts near-zero answers) cannot demand an unbounded number of
dials - this is the pacing engine's own internal caution, separate from and
in addition to the Safety Controller's independent ceiling.

The pacing engine ONLY returns a PacingRequest (a plain int + a reason
string). It has no reference to the Safety Controller, no flag to disable
it, and no path to the telecom provider - so there is no way for this class
to place a call on its own even if its math is wrong.
"""
from __future__ import annotations

from smartdialer.pacing.base import PacingRequest
from smartdialer.snapshot import CampaignSnapshot


class PredictivePacer:
    name = "predictive"

    def __init__(self, overdial_cap_ratio: float = 1.6, min_answer_rate_floor: float = 0.05):
        self.overdial_cap_ratio = overdial_cap_ratio
        self.min_answer_rate_floor = min_answer_rate_floor

    def decide(self, snap: CampaignSnapshot) -> PacingRequest:
        answer_rate = max(snap.rolling_answer_rate, self.min_answer_rate_floor)

        frac_free = min(1.0, snap.horizon_seconds / max(snap.avg_talk_seconds, 1.0))
        agents_freeing_soon = snap.connected_agents * frac_free
        capacity = snap.available_agents + agents_freeing_soon

        inflight_future_load = snap.calls_ringing * answer_rate
        headroom = max(0.0, capacity - inflight_future_load)

        raw_dials = headroom / answer_rate
        provider_adjusted = raw_dials * snap.provider_health
        hard_cap = snap.available_agents * self.overdial_cap_ratio
        requested = int(max(0.0, min(provider_adjusted, hard_cap)))

        reason = (
            f"available={snap.available_agents} + freeing_soon={agents_freeing_soon:.1f} "
            f"(connected={snap.connected_agents} x horizon/{snap.avg_talk_seconds:.0f}s talk) "
            f"= capacity={capacity:.1f}; minus inflight_load={inflight_future_load:.1f} "
            f"(ringing={snap.calls_ringing} x answer_rate={answer_rate:.2f}) "
            f"= headroom={headroom:.1f}; / answer_rate = raw_dials={raw_dials:.1f}; "
            f"x provider_health={snap.provider_health:.2f} = {provider_adjusted:.1f}; "
            f"capped at {hard_cap:.1f} (available x {self.overdial_cap_ratio} overdial ratio) "
            f"=> requesting {requested} new dials"
        )
        return PacingRequest(requested_calls=requested, mode="predictive", reason=reason)
