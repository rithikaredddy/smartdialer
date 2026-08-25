"""Reconciliation sweep for the "a worker crashed mid-call" failure mode.

Every other failure path in this codebase self-heals from inside the same
asyncio task that owns the call: the watchdog timeout in call_allocator.py
catches a silently hanging provider, and `_CallCtx.cas` catches an agent
that went OFFLINE underneath it. This module handles the one case those
can't reach: the task itself dies (process killed, uncaught exception,
`kill -9` on a pod) before it ever runs its own cleanup code. When that
happens, the call is left in a non-terminal state and its bound agent is
left in a non-AVAILABLE state forever - nothing else in the system will
ever touch either of them again, because the only code that knew how to
finish this call died with the worker that owned it.

The fix is what every real dialer needs: an out-of-band reconciliation
sweep that periodically looks for calls that have gone quiet (no event
applied in over `stale_after_seconds`) while still non-terminal, force-fails
them, and releases whatever agent they were holding. This is safe to run
concurrently with live traffic because it only acts on calls that are
provably stale by wall-clock time, and it reuses the same idempotent
apply_call_event / CAS-release paths as normal call handling - a genuinely
live call that was just updated is left untouched.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Optional

from smartdialer.call_allocator import release_agent_if_active
from smartdialer.models import CALL_TERMINAL_STATES, CallState
from smartdialer.store import InMemoryStore


@dataclass
class ReconciledCall:
    call_id: str
    agent_id: Optional[str]
    stale_seconds: float


async def reconcile_stuck_calls(
    store: InMemoryStore,
    stale_after_seconds: float,
    now: Optional[float] = None,
) -> list[ReconciledCall]:
    """Finds every non-terminal call whose last event is older than
    `stale_after_seconds` - i.e. no worker is plausibly still driving it -
    force-fails it via the normal idempotent event path, and releases its
    agent back to AVAILABLE. Returns what it reconciled, for logging and
    assertions. Intended to run on a periodic timer alongside the campaign
    tick loop in a real deployment."""
    now = now if now is not None else time.time()
    reconciled: list[ReconciledCall] = []

    for call in store.list_calls():
        if call.state in CALL_TERMINAL_STATES:
            continue
        age = now - call.updated_at
        if age < stale_after_seconds:
            continue

        agent_id = call.agent_id
        store.apply_call_event(
            call.call_id,
            f"reconcile-timeout:{call.call_id}:{now}",
            CallState.FAILED,
            now,
        )
        if agent_id:
            await release_agent_if_active(store, agent_id)

        reconciled.append(ReconciledCall(call_id=call.call_id, agent_id=agent_id, stale_seconds=age))

    return reconciled
