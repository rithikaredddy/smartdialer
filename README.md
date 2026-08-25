# SmartDialer

A production-oriented predictive/progressive outbound dialer core for a collections campaign platform.

SmartDialer demonstrates safe call pacing, agent and call state management, provider failure handling, distributed-systems-safe allocation, optimistic concurrency control, and recovery from real-world failure scenarios.

The project is implemented as runnable Python code with **64 automated tests**, including concurrency-race and out-of-order event scenarios.

## 🚀 Key Features

* **Progressive pacing** — maintains a safe 1-agent-to-1-call relationship.
* **Predictive pacing** — calculates dial volume using campaign conditions and historical metrics.
* **Non-bypassable safety controller** — independently recomputes the maximum safe call capacity before any call is launched.
* **Optimistic concurrency control** — prevents duplicate agent reservations and borrower claims using version-based compare-and-swap (CAS).
* **Idempotent call state machine** — safely handles duplicate and out-of-order provider events.
* **Provider abstraction** — supports reliable and intentionally chaotic telecom providers.
* **Per-call watchdogs** — prevents calls from remaining stuck when providers fail silently.
* **Failure recovery** — reconciles calls orphaned by crashed workers.
* **Concurrent worker simulation** — demonstrates race-free allocation across multiple asynchronous workers.
* **Load testing** — measures behavior across 100, 1,000, and 10,000 agents.
* **Executable failure demonstrations** — validates worker crashes, provider outages, agent drops, duplicate events, and out-of-order events.

## 🏗️ Architecture

The core execution flow is:

```text
Campaign.tick()
      │
      ▼
CampaignSnapshot
      │
      ├───────────────┐
      ▼               ▼
ProgressivePacer   PredictivePacer
      │               │
      └───────┬───────┘
              ▼
       PacingRequest
              │
              ▼
      SafetyController
              │
              ▼
       SafetyDecision
              │
              ▼
       CallAllocator
              │
              ▼
      TelecomProvider
              │
              ▼
       Provider Events
              │
              ▼
        State Machine
              │
              ▼
         InMemoryStore
```

### Safety-first call launching

The safety controller is deliberately designed as a chokepoint.

The pacing engine can only return a `PacingRequest`. It cannot directly access the call allocator or telecom provider.

Before any calls are launched:

1. A campaign snapshot is created.
2. The selected pacer calculates a requested call count.
3. The safety controller independently calculates its own capacity ceiling.
4. The request is clamped to the approved safety limit.
5. Only the approved call count is passed to the allocator.

This prevents a faulty or overly aggressive pacing engine from bypassing the safety layer.

## 🔄 State Management

### Agent State Machine

```text
OFFLINE ───────────────► AVAILABLE
                           │
                           ▼
                       RESERVED
                           │
                           ▼
                        DIALING
                        │      │
                        ▼      ▼
                   CONNECTED  WRAP_UP
                        │       │
                        └───────┘
                           │
                           ▼
                       AVAILABLE
```

An agent can transition to `OFFLINE` from any state to model crashes, logout, network loss, or sudden availability changes.

### Call State Machine

```text
QUEUED
  │
  ▼
RESERVED
  │
  ▼
INITIATED
  │
  ▼
RINGING
  │
  ▼
ANSWERED
  │
  ▼
CONNECTED
  │
  ▼
COMPLETED
```

Calls can also reach terminal `FAILED` or `CANCELLED` states.

Call events are protected by:

* Unique event IDs for duplicate detection.
* Monotonic state ranks for out-of-order event handling.
* Terminal-state handling for provider failures.

This allows the system to safely absorb duplicate, delayed, or reordered provider events.

## ⚡ Distributed Concurrency

Agent and borrower allocation uses **optimistic concurrency control** instead of relying on an in-process lock.

Each agent contains a version number. State transitions use a compare-and-swap operation:

```text
Read current version
       │
       ▼
Attempt CAS update
       │
       ├── Version matches ──► Update succeeds
       │
       └── Version changed ──► Retry / conflict
```

The in-memory store deliberately inserts an asynchronous delay between the read and CAS operations so concurrent workers genuinely race against one another.

This models the behavior expected when multiple workers communicate with a shared datastore such as PostgreSQL or Redis.

## ☎️ Telecom Provider Abstraction

The system separates the dialer from individual telecom providers through a provider protocol.

### Provider A

A reliable provider used as the baseline implementation.

### Provider B

A deliberately chaotic provider used to test resilience.

It can produce:

* Silent timeouts
* Duplicate events
* Out-of-order events
* `INITIATED` / `RINGING` reordering
* `COMPLETED` before `CONNECTED`

The dialer does not contain provider-specific special cases. Instead, the state machine and watchdog mechanisms handle these conditions generically.

## 🧪 Failure Scenarios

The project contains executable demonstrations for five important failure modes:

### 1. Worker crash

A worker can disappear while managing a call.

The recovery process identifies stale/orphaned calls and releases the affected agent.

### 2. Provider outage

A provider can silently stop producing events.

A per-call watchdog detects the timeout and fails the call instead of allowing it to remain stuck indefinitely.

### 3. Sudden agent drop

An agent can become unavailable while a call is active.

The call task detects the state change and stops managing the unavailable agent safely.

### 4. Duplicate events

The same provider event can be delivered more than once.

Event IDs make processing idempotent.

### 5. Out-of-order events

Provider events may arrive in an unexpected order.

The monotonic state-ranking system rejects invalid backward transitions while still allowing valid terminal transitions.

## 📊 Load Testing

The project includes measurements for:

| Agents |  Snapshot | Borrower Scan | Agent Scan | Workers | Reserved | Wall Time |
| -----: | --------: | ------------: | ---------: | ------: | -------: | --------: |
|    100 |  0.165 ms |      0.028 ms |   0.007 ms |     100 |      100 |   0.018 s |
|  1,000 |  1.498 ms |      0.262 ms |   0.075 ms |     200 |      400 |   0.086 s |
| 10,000 | 15.889 ms |      3.405 ms |   0.699 ms |     200 |      400 |   0.647 s |

The measurements highlight two primary scaling concerns:

1. The full `CampaignSnapshot` scan is `O(n)`.
2. Agent candidate enumeration becomes increasingly expensive under contention.

A production implementation could address these bottlenecks using incrementally maintained counters, database-side candidate selection, Redis sets, and sharded agent pools.

## 🧪 Testing

The repository contains **64 pytest tests** covering:

* State machines
* Pacing engines
* Safety controller
* Call allocation
* Telecom providers
* Campaign orchestration
* Failure scenarios
* Store concurrency
* Worker concurrency
* Agent allocation
* Borrower claiming

Run the complete test suite:

```bash
venv/bin/python -m pytest -v
```

## ⚙️ Installation

Clone the repository and create a virtual environment:

```bash
python3 -m venv venv
```

Install dependencies:

```bash
venv/bin/pip install -r requirements.txt
```

## ▶️ Running the Project

### Run tests

```bash
venv/bin/python -m pytest -v
```

### Run failure demonstrations

```bash
venv/bin/python -m smartdialer.failure_demos
```

### Run the scenario simulation

The simulation evaluates:

* 4 campaign scenarios
* 2 pacing strategies
* 2 telecom providers

for a total of 16 runs.

```bash
venv/bin/python -m simulation.run_simulation
```

Generated simulation results are written to:

```text
simulation/results/
```

### Run load tests

```bash
venv/bin/python -m smartdialer.load_test
```

The load test evaluates:

```text
100 agents
1,000 agents
10,000 agents
```

## 📁 Project Structure

```text
credresolve-smartdialer/
│
├── smartdialer/
│   ├── models.py
│   ├── state_machine.py
│   ├── store.py
│   ├── snapshot.py
│   ├── safety_controller.py
│   ├── call_allocator.py
│   ├── campaign.py
│   ├── worker.py
│   ├── recovery.py
│   ├── metrics.py
│   ├── simulation.py
│   ├── failure_demos.py
│   ├── load_test.py
│   │
│   ├── pacing/
│   │   ├── base.py
│   │   ├── progressive.py
│   │   └── predictive.py
│   │
│   └── providers/
│       ├── base.py
│       ├── provider_a.py
│       └── provider_b.py
│
├── simulation/
│   └── run_simulation.py
│
├── tests/
│   ├── test_call_allocator.py
│   ├── test_campaign.py
│   ├── test_failure_demos.py
│   ├── test_pacing.py
│   ├── test_providers.py
│   ├── test_safety_controller.py
│   ├── test_state_machine.py
│   ├── test_store_concurrency.py
│   └── test_worker_concurrency.py
│
├── docs/
│   ├── ARCHITECTURE.md
│   └── ADR.md
│
├── requirements.txt
├── pyproject.toml
└── .gitignore
```

## 🧠 Design Principles

The project focuses on several important distributed-systems and production-engineering principles:

* **Safety before throughput**
* **Idempotency over special-case recovery**
* **Optimistic concurrency over process-local locking**
* **Explicit state machines over implicit state transitions**
* **Provider abstraction over provider-specific logic**
* **Executable correctness proofs over documentation-only claims**
* **Measured performance over assumed performance**
* **Recovery as part of the system design, not an afterthought**

## 🔮 Production Evolution

The current implementation intentionally uses an in-memory store and asynchronous workers to make the correctness mechanisms easy to test and demonstrate.

A production deployment could evolve toward:

```text
                    ┌─────────────────┐
                    │ Campaign API    │
                    └────────┬────────┘
                             │
                             ▼
                    ┌─────────────────┐
                    │ Work Queue      │
                    └────────┬────────┘
                             │
                 ┌───────────┼───────────┐
                 ▼           ▼           ▼
              Worker 1    Worker 2    Worker N
                 │           │           │
                 └───────────┼───────────┘
                             ▼
                    ┌─────────────────┐
                    │ PostgreSQL /    │
                    │ Redis           │
                    └─────────────────┘
```

The existing CAS-based mutation model is designed so that replacing the in-memory store with a shared datastore does not require changing the higher-level allocation contracts.

## 📚 Documentation

Detailed design documentation is available in:

```text
docs/ARCHITECTURE.md
docs/ADR.md
```

These documents cover the system architecture, state machines, concurrency model, safety guarantees, scaling analysis, and architecture decisions.

---

**SmartDialer** is designed as a systems-engineering demonstration of safe outbound dialing, concurrency correctness, failure resilience, and measurable scalability.
