"""State transition logic for Agent and Call.

The guiding rule for Call events (from the assignment brief): "Don't assume
that external systems will behave nicely." Every event that reaches
`apply_call_event` may be a duplicate, may arrive out of order, or may race
with a worker crash. The function must always leave the call in a sensible,
terminal-respecting state and must never raise on "weird but real" input -
it should reject/ignore and say why, not crash the worker.
"""
from __future__ import annotations

from dataclasses import dataclass

from smartdialer.models import (
    AGENT_TRANSITIONS,
    CALL_STATE_RANK,
    CALL_TERMINAL_STATES,
    Agent,
    AgentState,
    Call,
    CallState,
)


class InvalidAgentTransition(Exception):
    pass


def validate_agent_transition(current: AgentState, target: AgentState) -> None:
    if target not in AGENT_TRANSITIONS.get(current, set()) and target != current:
        raise InvalidAgentTransition(f"{current} -> {target} is not an allowed agent transition")


@dataclass
class CallEventResult:
    applied: bool
    reason: str
    call: Call


def apply_call_event(call: Call, event_id: str, target_state: CallState, at: float) -> CallEventResult:
    """Idempotently apply a provider event to a call.

    Handles, by construction, the three "don't trust the provider" cases
    called out in the brief:

    1. Duplicate events (same event_id seen twice) -> no-op.
    2. Duplicate/late state re-delivery (ANSWERED, ANSWERED, ANSWERED, COMPLETED)
       -> only the first ANSWERED advances state; the repeats are rank<=current
       and are ignored; COMPLETED (terminal) is always allowed to close the call.
    3. Out-of-order delivery (COMPLETED, ANSWERED, RINGING) -> COMPLETED closes
       the call immediately (terminal states are reachable from any non-terminal
       state); the ANSWERED/RINGING that arrive afterwards hit a terminal call
       and are ignored. Final state is COMPLETED either way - order-independent.
    """
    # 1. Duplicate event id -> ignore outright, regardless of state.
    if event_id in call.processed_event_ids:
        return CallEventResult(False, "duplicate_event_id_ignored", call)
    call.processed_event_ids.add(event_id)

    # 2. Terminal calls are closed books. Any further event is filed as a
    #    reconciliation note but never mutates state.
    if call.state in CALL_TERMINAL_STATES:
        call.history.append(f"[{at:.3f}] ignored {target_state} - call already terminal ({call.state})")
        return CallEventResult(False, "ignored_terminal_call", call)

    # 3. Terminal target is always acceptable from a non-terminal state - a
    #    call can fail/get cancelled/complete at any point in its lifecycle.
    if target_state in CALL_TERMINAL_STATES:
        call.state = target_state
        call.updated_at = at
        if target_state == CallState.COMPLETED:
            call.completed_at = at
        call.history.append(f"[{at:.3f}] {target_state} (terminal)")
        return CallEventResult(True, "applied_terminal", call)

    # 4. Non-terminal target: only accept forward progress. Anything at or
    #    below the current rank is a duplicate/stale/out-of-order echo.
    if CALL_STATE_RANK[target_state] <= CALL_STATE_RANK[call.state]:
        call.history.append(f"[{at:.3f}] ignored {target_state} - rank <= current ({call.state})")
        return CallEventResult(False, "ignored_out_of_order_or_stale", call)

    if target_state == CallState.ANSWERED:
        call.answered_at = at
    call.state = target_state
    call.updated_at = at
    call.history.append(f"[{at:.3f}] {target_state}")
    return CallEventResult(True, "applied", call)
