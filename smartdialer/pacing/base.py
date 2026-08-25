from __future__ import annotations

from dataclasses import dataclass


@dataclass
class PacingRequest:
    requested_calls: int
    mode: str
    reason: str
