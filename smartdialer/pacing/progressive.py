"""Progressive pacing: one available agent, one outbound call. No overdial,
by construction - the Safety Controller ceiling for this mode is simply
`available_agents`, so progressive mode can never itself abandon a call."""
from __future__ import annotations

from smartdialer.pacing.base import PacingRequest
from smartdialer.snapshot import CampaignSnapshot


class ProgressivePacer:
    name = "progressive"

    def decide(self, snap: CampaignSnapshot) -> PacingRequest:
        n = snap.available_agents
        return PacingRequest(
            requested_calls=n,
            mode="progressive",
            reason=f"{n} agents AVAILABLE -> dial exactly {n} (1 call per available agent, no overdial)",
        )
