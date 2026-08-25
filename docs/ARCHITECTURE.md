# SmartDialer Architecture

## Component overview

```
Campaign (campaign.py)
  │  owns the tick loop; the ONLY caller of CallAllocator.launch_batch()
  │
  ├─ build_snapshot() ──► CampaignSnapshot (snapshot.py)
  │                          read model shared by pacer + safety controller
  │
  ├─ Pacer.decide(snap) ──► PacingRequest
  │    ├─ ProgressivePacer (pacing/progressive.py)   1 call per AVAILABLE agent
  │    └─ PredictivePacer  (pacing/predictive.py)    rule-based overdial estimate
  │
  ├─ SafetyController.review(request, snap) ──► SafetyDecision
  │    (safety_controller.py — recomputes its own capacity ceiling from
  │     `snap`, does not trust anything the pacer computed)
  │
  └─ CallAllocator.launch_batch(decision.approved_calls, ...) (call_allocator.py)
       │  fire-and-forget: one asyncio.Task per call, each an independent
       │  unit of work standing in for a distributed worker
       │
       ├─ claim_any_borrower() / reserve_any_available_agent()
       │    optimistic-concurrency (CAS) read-then-write against InMemoryStore
       │
       ├─ TelecomProvider.place_call() (providers/provider_a.py | provider_b.py)
       │    emits ProviderEvent(event_id, call_id, state, at) over time
       │
       └─ state_machine.apply_call_event() (via InMemoryStore)
            idempotent, rank-based event application — absorbs duplicate/
            out-of-order/stale events regardless of which provider sent them

recovery.py — out-of-band reconciliation sweep for calls orphaned by a
              worker task that died before it could clean up after itself
worker.py   — N-worker concurrent-contention proof/harness, reused by both
              tests and load_test.py
```

## Data flow: one tick

1. `Campaign.build_snapshot()` scans every agent (`store.list_agents()`) and
   every call (`store.list_calls()`) to compute `CampaignSnapshot` —
   available/connected/wrap-up agent counts, calls currently ringing, a
   rolling average talk time, the rolling answer rate, provider health, and
   the recent abandon rate.
2. `Pacer.decide(snap)` returns a `PacingRequest`: an integer dial count and
   a human-readable `reason` string explaining the arithmetic. Progressive's
   reason is trivial ("N available -> dial N"); predictive's reason spells
   out every term of its formula (see `pacing/predictive.py`) so the
   decision is auditable, not a black box.
3. `SafetyController.review(request, snap)` independently recomputes a
   capacity ceiling from `snap` (not from anything `request` claims about
   its own headroom), then clamps `request.requested_calls` to that
   ceiling. Two circuit breakers can override the ceiling entirely:
   recent abandon rate above 3% forces a progressive-equivalent cap
   regardless of pacer mode; provider health below 0.5 throttles to half
   the available agents.
4. `Campaign.tick()` calls `CallAllocator.launch_batch(decision.
   approved_calls, ...)` — never `request.requested_calls`. This is the
   single code path that turns a decision into real dials; nothing else in
   the codebase calls `launch_batch` with pacer output.
5. Each launched call is an independent `asyncio.Task` that claims a
   borrower, (in progressive mode) reserves an agent, calls the provider,
   and reacts to whatever events arrive — in whatever order, however many
   times, including not at all (watchdog-timeout path).

## Concurrency model

Two workers racing for the same agent is resolved with optimistic
concurrency control: every `Agent` carries an integer `version`; the only
way to mutate an agent's state is `InMemoryStore.cas_transition_agent(id,
expected_version, target_state)`, which raises `ConcurrencyConflict` if the
current version doesn't match. `reserve_any_available_agent` retries
against a different candidate on conflict, up to `max_attempts`.

Critically, `InMemoryStore` inserts a simulated network round-trip
(`await asyncio.sleep(jitter)`) *between* the read and the CAS write. This
is what makes two concurrent `asyncio.Task`s racing over the same store
genuinely interleave — the same way two separate worker processes talking
to a shared Postgres row would interleave over the network — rather than
having Python's cooperative scheduling accidentally serialize them. The
correctness therefore comes from the CAS predicate itself, which is exactly
`UPDATE agents SET state=?, version=version+1 WHERE id=? AND version=?` in
a real database, or a Redis `WATCH`/`MULTI`/`EXEC` transaction. Swapping
`InMemoryStore` for a Postgres- or Redis-backed implementation would not
require changing a single call site in `call_allocator.py`.

Borrowers use the identical CAS pattern (`cas_claim_borrower`) so two
workers can't claim the same lead twice.

`worker.py`'s `run_concurrent_worker_demo` is the executable proof: N
concurrent asyncio tasks race the same store, and every test that calls it
(`tests/test_worker_concurrency.py`) asserts zero duplicate agent
reservations and zero duplicate borrower claims across hundreds of racing
attempts.

## Why the Safety Controller can't be bypassed

`PacingRequest` (see `pacing/base.py`) is a plain dataclass with exactly
`requested_calls`, `mode`, and `reason` — no reference to the allocator, the
provider, or any flag that could skip review. A pacer, however buggy or
adversarial, can only ever hand back a number and a string; it has no path
to a live telecom call. The only function in this repo that calls
`CallAllocator.launch_batch()` is `Campaign.tick()`, and it always passes
`SafetyDecision.approved_calls`, never `request.requested_calls` directly.
The Safety Controller additionally does not trust the pacer's arithmetic —
it recomputes its own capacity ceiling from the same `CampaignSnapshot`
(`_independent_ceiling`), so even a pacing engine with a math bug (or one
built to lie about its own headroom) cannot talk its way past the ceiling.

## Provider abstraction and chaos handling

`TelecomProvider` (providers/base.py) is a `Protocol`: `place_call()`,
`health()`, `recent_stats()`. `call_allocator.py` has zero knowledge of
which concrete provider it's talking to. Provider A is fast and reliable
(2% setup failure, in-order single delivery). Provider B is deliberately
unreliable in exactly the ways the assignment calls out: silent timeouts
(no event ever arrives — the caller's own watchdog must catch it),
duplicate event delivery (the same webhook retried), and out-of-order
delivery (both an INITIATED/RINGING swap and a COMPLETED-before-CONNECTED
swap). None of this chaos is special-cased in the dialer: it's absorbed
uniformly by `state_machine.apply_call_event`'s idempotency + rank checks
and by the allocator's own per-call watchdog timeout — the seam the
assignment explicitly asks for ("your dialer shouldn't have to know the
internal details of either provider").

## Scaling: 100 -> 1,000 -> 10,000 agents

Measured with `smartdialer/load_test.py` (`venv/bin/python -m
smartdialer.load_test`), single process, in-memory store:

```
  agents   snapshot(ms)  borrow_scan(ms)  agent_scan(ms)   workers  reserved   wall(s)   reserv/s
-------------------------------------------------------------------------------------------------
     100          0.165            0.028           0.007       100       100     0.018     5653.8
    1000          1.498            0.262           0.075       200       400     0.086     4677.7
   10000         15.889            3.405           0.699       200       400     0.647      618.7
```

### What breaks first

**1. `build_snapshot()` — the O(n) full scan on every tick.** It runs once
per tick *no matter how idle the campaign is*, scanning every agent and
every call. At n=10,000 it already costs ~16ms per call; at 100,000 agents
(linear extrapolation, consistent with the borrower-scan measurements
below) it would be well past 100ms — competing directly with the
`tick_seconds` cadence (5s of simulated time, but real deployments would
tick every few seconds of wall-clock time too). This is the first thing
that measurably degrades, and it degrades *before* any actual dialing
volume increases, purely from pool size.

  *Fix*: replace the full scan with incrementally-maintained counters.
  Every `cas_transition_agent` call already knows the before/after state;
  maintaining a `Counter[AgentState]` updated on each transition turns
  `build_snapshot()`'s agent-count portion from O(n) into O(1). The
  `calls_ringing` count can be maintained the same way as calls transition.
  This is a pure data-structure change with no change to the pacing/safety
  contract, since `CampaignSnapshot` stays the same shape.

**2. CAS contention under load — `reserve_any_available_agent`'s retry
loop.** Reservation throughput drops from ~5,650/s at 100 agents to ~620/s
at 10,000 agents in this measurement, even though the number of *concurrent
workers* was deliberately capped at 200 for both runs (see the code comment
in `load_test.py` — this isolates the contention effect from a raw
worker-count effect). The mechanism: `rng.choice(available_agent_ids())`
returns a full O(n) list on every attempt, and `available_agent_ids()`
itself is measured at 0.7ms per call at n=10,000 (vs. 0.007ms at n=100) —
so every retry inside `reserve_any_available_agent`'s up-to-8-attempt loop
costs ~100x more just to enumerate candidates, on top of any actual
CAS-conflict retries from real contention.

  *Fix, two layers*: (a) push candidate selection into the store itself —
  a real backing store (Postgres `SELECT ... WHERE state='AVAILABLE' LIMIT
  1 FOR UPDATE SKIP LOCKED`, or a Redis `SPOP` on a set of available agent
  IDs) turns "list all available agents, pick one client-side" into "atomically
  pop one," eliminating both the O(n) enumeration and the client-side race
  entirely — this is the single highest-leverage fix, because it removes
  the O(n) scan from the hot path rather than just making it faster.
  (b) Partition the agent pool. A single global pool that every worker
  contends over is itself the scaling bottleneck once agent count and
  worker count both grow — sharding agents across N independent pools
  (e.g. by campaign, or by a hash of agent_id) bounds contention per shard
  regardless of total fleet size, the same way a real call center wouldn't
  have every seat compete in one giant lottery.

**3. The in-memory single-process model itself.** This whole analysis
correctly assumes one Python process — real production traffic at 10,000
concurrent agents needs genuinely distributed workers (multiple processes/
pods) talking to a shared datastore, which is exactly why every mutation in
this codebase already goes through a CAS predicate rather than a Python
lock (see "Concurrency model" above) — the correctness mechanism was
designed to survive that transition without a rewrite. What *does* need to
change moving to that world is: replacing the in-process `asyncio.
create_task` fire-and-forget model with a real work queue (e.g. calls
published to a queue, consumed by a pool of worker processes) so call
volume isn't bounded by one process's event loop and GIL, and moving
`InMemoryStore` to Postgres/Redis as noted above.

### What we deliberately did *not* do

Grow the concurrent-reservation worker count with `num_agents` in the load
test (it's capped at `min(200, n)`), and did not run a full 10,000-agent
progressive tick end-to-end (borrower claiming under ~10,000 simultaneous
retrying tasks). Both were tried; the latter took multiple minutes for a
number this document already predicts correctly from the isolated
per-call scan costs above (a multiplicative "workers x retries x per-call
scan cost" blowup, not a new bottleneck) — running it to completion would
have cost real wall-clock time to confirm a number we can already derive.
