"""Core domain model: Agent, Call, Borrower and their state enums.

Design note: Agent and Call are plain, storage-agnostic dataclasses. All
mutation happens through smartdialer.store (for Agent, via CAS) and
smartdialer.state_machine (for Call, via idempotent event application).
Nothing in this module talks to the network or the clock directly, which
is what makes the state machines unit-testable without any I/O.
"""
from __future__ import annotations

import itertools
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


_id_counter = itertools.count(1)


def next_id(prefix: str) -> str:
    return f"{prefix}-{next(_id_counter)}-{int(time.time() * 1000) % 100000}"


class AgentState(str, Enum):
    OFFLINE = "OFFLINE"
    AVAILABLE = "AVAILABLE"
    RESERVED = "RESERVED"
    DIALING = "DIALING"
    CONNECTED = "CONNECTED"
    WRAP_UP = "WRAP_UP"
    PAUSED = "PAUSED"


# Allowed Agent transitions. Keys are "from" states, values are the set of
# "to" states reachable directly. OFFLINE is reachable from anywhere because
# an agent can disappear (crash, logout, network loss) at any point in its
# lifecycle - the assignment explicitly calls this out ("what happens when
# the agent disappears during call setup").
#
# DIALING -> WRAP_UP (in addition to the "normal" DIALING -> CONNECTED ->
# WRAP_UP path) exists for a real out-of-order-delivery case, not a
# hypothetical one: a chaotic provider can deliver a call's COMPLETED event
# before its CONNECTED event (see providers/provider_b.py's reorder_rate).
# When that happens the agent is still DIALING from the agent-state-machine's
# point of view when the call ends, but the agent genuinely still needs
# wrap-up time - the call really did happen, we just never got told to mark
# the agent CONNECTED first. Without this edge, that CAS would fail, the
# allocator's ConcurrencyConflict handler would stop managing the agent, and
# it would be stranded in DIALING forever with no call to blame it on.
AGENT_TRANSITIONS: dict[AgentState, set[AgentState]] = {
    AgentState.OFFLINE: {AgentState.AVAILABLE},
    AgentState.AVAILABLE: {AgentState.RESERVED, AgentState.PAUSED, AgentState.OFFLINE},
    AgentState.RESERVED: {AgentState.DIALING, AgentState.AVAILABLE, AgentState.OFFLINE},
    AgentState.DIALING: {AgentState.CONNECTED, AgentState.WRAP_UP, AgentState.AVAILABLE, AgentState.OFFLINE},
    AgentState.CONNECTED: {AgentState.WRAP_UP, AgentState.OFFLINE},
    AgentState.WRAP_UP: {AgentState.AVAILABLE, AgentState.OFFLINE},
    AgentState.PAUSED: {AgentState.AVAILABLE, AgentState.OFFLINE},
}


class CallState(str, Enum):
    QUEUED = "QUEUED"
    RESERVED = "RESERVED"
    INITIATED = "INITIATED"
    RINGING = "RINGING"
    ANSWERED = "ANSWERED"
    CONNECTED = "CONNECTED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


CALL_TERMINAL_STATES = {CallState.COMPLETED, CallState.FAILED, CallState.CANCELLED}

# Monotonic "progress rank" used by the state machine to detect duplicate /
# out-of-order / stale events. Non-terminal states are strictly increasing;
# terminal states are all rank-equal to "the end" and are reachable from any
# non-terminal state (a call can fail or get cancelled at any point).
CALL_STATE_RANK: dict[CallState, int] = {
    CallState.QUEUED: 0,
    CallState.RESERVED: 1,
    CallState.INITIATED: 2,
    CallState.RINGING: 3,
    CallState.ANSWERED: 4,
    CallState.CONNECTED: 5,
    CallState.COMPLETED: 6,
    CallState.FAILED: 6,
    CallState.CANCELLED: 6,
}


@dataclass
class Borrower:
    borrower_id: str
    phone: str
    campaign_id: str


@dataclass
class Agent:
    agent_id: str
    state: AgentState = AgentState.OFFLINE
    version: int = 0  # optimistic-concurrency token, see store.py
    current_call_id: Optional[str] = None
    updated_at: float = field(default_factory=time.time)
    # rolling stats used by the predictive pacing engine
    total_talk_seconds: float = 0.0
    completed_calls: int = 0


@dataclass
class Call:
    call_id: str
    campaign_id: str
    borrower_id: str
    provider_name: str
    state: CallState = CallState.QUEUED
    agent_id: Optional[str] = None  # bound at RESERVED (progressive) or ANSWERED (predictive)
    mode: str = "progressive"  # "progressive" | "predictive" - which pacing engine created it
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    answered_at: Optional[float] = None
    completed_at: Optional[float] = None
    processed_event_ids: set[str] = field(default_factory=set)
    history: list[str] = field(default_factory=list)  # human-readable transition log
    abandoned: bool = False  # connected but no agent available in time
