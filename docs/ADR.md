# Architecture Decision Record

Short-form decisions, in the order they most affect how the system behaves
under load and under failure. See [`docs/ARCHITECTURE.md`](ARCHITECTURE.md)
for the full component/data-flow diagrams and the scaling analysis.

## ADR-1: Optimistic concurrency (CAS) instead of locks

**Decision**: Every agent/borrower mutation goes through a version-checked
compare-and-swap (`InMemoryStore.cas_transition_agent`,
`cas_claim_borrower`), never an in-process lock.

**Why**: The assignment's core distributed-systems question — two workers
racing for the same available agent — has no correct answer built on a
Python `Lock`, because in a real deployment the two workers are different
processes (or machines) with no shared memory to lock. CAS is the
mechanism that's actually available in a distributed system: a version
column and a conditional write. `InMemoryStore` implements exactly that
predicate and deliberately inserts a simulated network delay between read
and write so concurrent `asyncio` tasks genuinely race, proving the
mechanism rather than asserting it.

**Consequence**: The store can be swapped for a real Postgres- or
Redis-backed implementation without changing any call site in
`call_allocator.py` — the correctness contract lives in the CAS predicate,
not in this process's scheduler.

## ADR-2: Safety Controller as a structurally non-bypassable chokepoint

**Decision**: Pacing engines return a plain `(count, mode, reason)` value
object with no reference to the allocator or provider. `Campaign.tick()` is
the only function that calls `CallAllocator.launch_batch()`, and it always
passes the Safety Controller's `approved_calls`, never the pacer's raw
request. The Safety Controller recomputes its own capacity ceiling from the
shared `CampaignSnapshot` rather than trusting anything the pacer computed.

**Why**: "The pacing engine cannot bypass the safety controller" needs to
be true by construction, not by convention — a predictive algorithm that's
buggy, or later modified by someone who doesn't know the invariant, must
still be physically incapable of placing a call directly. Making the
pacer's return type carry no capability to dial anything achieves that
without runtime checks.

**Consequence**: Adding a third pacing strategy later requires zero new
trust — any `Pacer` (see the `Protocol` in `campaign.py`) is automatically
subject to the same review, because there is no other path to
`launch_batch`.

## ADR-3: In-memory store, designed to be swapped

**Decision**: `InMemoryStore` is the only backing store implemented, but
every method signature and every correctness mechanism (CAS, version
numbers, idempotent event application) is written as if it were a real
database or Redis instance — including the simulated network latency.

**Why**: Building a real Postgres/Redis integration wasn't the point of
this assignment; proving the concurrency and idempotency mechanisms are
correct under real interleaving was. Keeping the store in-memory kept the
test suite fast (64 tests run in under 10 seconds) while the CAS-based API
surface is what would actually need to exist against a real datastore.

**Consequence**: This is explicitly called out as the first thing to
change for a real distributed deployment (see
[`docs/ARCHITECTURE.md`](ARCHITECTURE.md#scaling-100--1000--10000-agents)) —
not a hidden limitation, a scoped-out one.

## ADR-4: Fire-and-forget `asyncio.Task` per call

**Decision**: `CallAllocator.launch_batch()` creates one `asyncio.Task` per
approved call and does not await any of them from the tick loop.

**Why**: A real dialer's pacing decision loop must never block on a live
call — ticks need to keep happening on their own cadence regardless of how
long individual calls take. Modeling each call as an independent,
un-awaited task is the closest single-process analogue to "an independent
unit of work a distributed worker would pick up," and it's what makes the
worker-crash and watchdog-timeout failure modes meaningful to test: a task
can die, hang, or race another task without stalling anything else.

**Consequence**: Anything that dies inside one of these tasks before
reaching its own cleanup code (a genuine worker crash, not a caught
exception) leaves state behind that nothing else will ever touch — which is
exactly why `recovery.py`'s reconciliation sweep exists as a separate,
periodic mechanism rather than relying on each task to always clean up
after itself.

## ADR-5: How to get predictive's utilization benefit without losing progressive's safety guarantee

*(the assignment's closing question, answered directly)*

Don't build a third pacing algorithm — build the two-layer split this
codebase already uses, and lean harder on the second layer:

1. **Let the pacer be aggressive; make the enforcement layer conservative
   and independent.** Predictive pacing's value is entirely in its
   forecast (`agents_freeing_soon`, `inflight_future_load`) — it should be
   allowed to guess generously, because guessing is cheap. What must never
   be generous is the thing standing between a guess and a live outbound
   call. That's what `SafetyController._independent_ceiling` already does:
   it recomputes headroom from the same snapshot without reading a single
   number the pacer produced, so an overconfident predictive request gets
   clamped by math the pacer has no influence over. This is the
   architectural core of the answer — utilization comes from the pacer's
   optimism, safety comes from a second, distrustful recomputation, and the
   two are strictly decoupled.

2. **Make the fallback automatic and state-triggered, not manual.** The
   safety controller can't just clamp overdial after the fact — abandoned
   calls (answered, no agent free) are a compliance problem the moment they
   happen, not a metric to review later. The `recent_abandon_rate` circuit
   breaker in `safety_controller.py` forces a strictly progressive-
   equivalent cap (`available_agents`, the same ceiling progressive uses)
   the instant abandonment crosses a threshold, regardless of what
   predictive requested that tick. This gives predictive dialing a
   self-correcting ceiling: it gets to run hot exactly as long as it isn't
   producing abandoned calls, and reverts to progressive's deterministic
   guarantee the moment it does — automatically, tick by tick, without a
   human intervening.

3. **Treat provider health as a second, independent throttle.** Predictive
   math that assumes a healthy provider is exactly the guess most likely to
   be wrong during an outage — which is also when overdialing is most
   dangerous (calls stack up against a struggling provider with no agents
   free to take them). Gating on `provider.health()` independently of the
   abandon-rate breaker means a provider degrading *before* abandonment
   shows up in the rolling window still gets caught.

4. **Keep the forecast horizon short and the formula auditable.** The
   predictive engine here forecasts `agents_freeing_soon` over a
   30-second horizon, not a long one — the shorter the horizon, the less
   the forecast can drift from reality before the next tick corrects it. And
   because every term of the formula is logged in plain language (see
   `pacing/predictive.py`'s `reason` string), a human reviewing a bad tick
   can see exactly which input was wrong, rather than debugging a model.

The net effect measured in this repo's own simulation
(`simulation/results/report.txt`): predictive mode gains modest utilization
over progressive in every scenario (e.g. 9.0% vs 8.8% in `A_hot_short`)
while abandonment stays at 0% in the large majority of scenario/provider
combinations and only surfaces at all (2.1-2.3%) in the single hottest,
shortest-talk-time scenario — where predictive's overdial bet is most
aggressive and the 3%-abandon-rate breaker is actively engaging, capping
subsequent ticks back toward progressive's cap rather than letting
abandonment run unbounded. That is the expected and intended tradeoff
surface, not a bug: predictive should look most like progressive when
there's no headroom to exploit, and diverge from it — under an active
safety net — exactly when there's real utilization on the table.
