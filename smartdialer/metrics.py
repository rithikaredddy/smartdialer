"""Rolling metrics used both to build CampaignSnapshot (feeding pacing +
safety) and to report simulation results (utilization, calls initiated/
connected, pacing decisions, safety-controller decisions)."""
from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass
class DecisionLogEntry:
    at: float
    pacing_mode: str
    requested: int
    approved: int
    action: str
    pacing_reason: str
    safety_reason: str


class Metrics:
    def __init__(self, answer_window: int = 100):
        self.answer_window = answer_window
        self._answer_outcomes: list[bool] = []  # True = answered
        self.calls_initiated = 0
        self.calls_connected = 0
        self.calls_completed = 0
        self.calls_failed = 0
        self.calls_abandoned = 0  # connected but no agent available
        self.agent_busy_seconds = 0.0
        self.decision_log: list[DecisionLogEntry] = []
        self._abandon_outcomes: list[bool] = []

    def record_call_answered(self, answered: bool) -> None:
        self._answer_outcomes.append(answered)
        if len(self._answer_outcomes) > self.answer_window:
            self._answer_outcomes.pop(0)

    def record_abandon_outcome(self, abandoned: bool) -> None:
        self._abandon_outcomes.append(abandoned)
        if len(self._abandon_outcomes) > self.answer_window:
            self._abandon_outcomes.pop(0)

    @property
    def rolling_answer_rate(self) -> float:
        if not self._answer_outcomes:
            return 0.3  # neutral prior before we have any data this run
        return sum(self._answer_outcomes) / len(self._answer_outcomes)

    @property
    def recent_abandon_rate(self) -> float:
        if not self._abandon_outcomes:
            return 0.0
        return sum(self._abandon_outcomes) / len(self._abandon_outcomes)

    def log_decision(self, pacing_mode: str, requested: int, approved: int, action: str, pacing_reason: str, safety_reason: str) -> None:
        self.decision_log.append(
            DecisionLogEntry(time.time(), pacing_mode, requested, approved, action, pacing_reason, safety_reason)
        )
