import time

import pytest

from smartdialer.models import AgentState, Call, CallState
from smartdialer.state_machine import (
    InvalidAgentTransition,
    apply_call_event,
    validate_agent_transition,
)


def _call(**kwargs) -> Call:
    defaults = dict(call_id="c1", campaign_id="camp", borrower_id="b1", provider_name="provider_a")
    defaults.update(kwargs)
    return Call(**defaults)


class TestAgentTransitions:
    def test_offline_to_available_allowed(self):
        validate_agent_transition(AgentState.OFFLINE, AgentState.AVAILABLE)  # no raise

    def test_available_to_reserved_allowed(self):
        validate_agent_transition(AgentState.AVAILABLE, AgentState.RESERVED)

    def test_can_go_offline_from_any_state(self):
        for s in AgentState:
            if s == AgentState.OFFLINE:
                continue
            validate_agent_transition(s, AgentState.OFFLINE)

    def test_offline_to_connected_rejected(self):
        with pytest.raises(InvalidAgentTransition):
            validate_agent_transition(AgentState.OFFLINE, AgentState.CONNECTED)

    def test_available_to_connected_rejected(self):
        with pytest.raises(InvalidAgentTransition):
            validate_agent_transition(AgentState.AVAILABLE, AgentState.CONNECTED)

    def test_same_state_is_a_noop_not_an_error(self):
        validate_agent_transition(AgentState.AVAILABLE, AgentState.AVAILABLE)


class TestCallEventApplication:
    def test_normal_forward_progress_applies(self):
        call = _call()
        r = apply_call_event(call, "e1", CallState.INITIATED, time.time())
        assert r.applied
        assert call.state == CallState.INITIATED

    def test_duplicate_event_id_is_noop(self):
        call = _call()
        r1 = apply_call_event(call, "e1", CallState.ANSWERED, time.time())
        r2 = apply_call_event(call, "e1", CallState.ANSWERED, time.time())
        assert r1.applied
        assert not r2.applied
        assert r2.reason == "duplicate_event_id_ignored"

    def test_stale_out_of_order_event_ignored(self):
        call = _call()
        apply_call_event(call, "e1", CallState.CONNECTED, time.time())
        r = apply_call_event(call, "e2", CallState.RINGING, time.time())  # lower rank, arrives late
        assert not r.applied
        assert call.state == CallState.CONNECTED  # unchanged

    def test_terminal_state_reachable_from_any_non_terminal_state(self):
        call = _call()
        apply_call_event(call, "e1", CallState.INITIATED, time.time())
        r = apply_call_event(call, "e2", CallState.FAILED, time.time())
        assert r.applied
        assert call.state == CallState.FAILED

    def test_terminal_call_ignores_all_further_events(self):
        call = _call()
        apply_call_event(call, "e1", CallState.COMPLETED, time.time())
        r = apply_call_event(call, "e2", CallState.ANSWERED, time.time())
        assert not r.applied
        assert r.reason == "ignored_terminal_call"
        assert call.state == CallState.COMPLETED

    def test_out_of_order_delivery_completed_answered_ringing(self):
        """The brief's own example: events land as COMPLETED, ANSWERED,
        RINGING. Final state must be COMPLETED, order-independent."""
        call = _call()
        r_completed = apply_call_event(call, "e1", CallState.COMPLETED, time.time())
        r_answered = apply_call_event(call, "e2", CallState.ANSWERED, time.time())
        r_ringing = apply_call_event(call, "e3", CallState.RINGING, time.time())
        assert r_completed.applied
        assert not r_answered.applied
        assert not r_ringing.applied
        assert call.state == CallState.COMPLETED

    def test_completed_at_recorded_only_on_completed(self):
        call = _call()
        apply_call_event(call, "e1", CallState.FAILED, time.time())
        assert call.completed_at is None

        call2 = _call(call_id="c2")
        apply_call_event(call2, "e1", CallState.COMPLETED, time.time())
        assert call2.completed_at is not None

    def test_answered_at_recorded(self):
        call = _call()
        t = time.time()
        apply_call_event(call, "e1", CallState.ANSWERED, t)
        assert call.answered_at == t
