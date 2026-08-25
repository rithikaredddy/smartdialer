"""Point-in-time view of campaign state, computed fresh on every pacing
tick from the store + rolling metrics. Both pacing engines and the Safety
Controller read the *same* snapshot type, which matters: the Safety
Controller does not trust the pacing engine's arithmetic, it recomputes its
own ceiling from this snapshot independently (see safety_controller.py).
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass
class CampaignSnapshot:
    available_agents: int
    connected_agents: int
    wrap_up_agents: int
    calls_ringing: int  # INITIATED/RINGING/ANSWERED-not-yet-agent-bound, i.e. in-flight risk
    avg_talk_seconds: float
    avg_wrap_seconds: float
    horizon_seconds: float
    rolling_answer_rate: float
    provider_health: float
    recent_abandon_rate: float
