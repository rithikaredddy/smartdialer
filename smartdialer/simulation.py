"""Scenario simulation harness.

Runs the full stack (pacing -> safety -> allocator -> providers, via
campaign.py) across a matrix of scenarios and reports the numbers the
assignment asks for: utilization, calls initiated/connected, and a summary
of every pacing/safety decision made along the way.

Scenario definitions (A/B/C/D) are this project's own choice of a
representative 2x2 grid - low/high answer rate crossed with short/long talk
time, since those are exactly the two variables that drive the predictive
pacing formula (see pacing/predictive.py) and therefore are the two
variables most likely to expose a pacing bug. Each scenario is run against
both pacers (progressive, predictive) and both providers (A: reliable,
B: chaotic - elevated timeouts/duplicates/reordering) to separate "does
pacing strategy matter" from "does provider reliability matter."
"""
from __future__ import annotations

from dataclasses import dataclass

from smartdialer.call_allocator import CallAllocator
from smartdialer.campaign import Campaign, CampaignConfig
from smartdialer.metrics import Metrics
from smartdialer.models import Agent, AgentState, Borrower
from smartdialer.pacing.predictive import PredictivePacer
from smartdialer.pacing.progressive import ProgressivePacer
from smartdialer.providers.provider_a import ProviderA
from smartdialer.providers.provider_b import ProviderB
from smartdialer.safety_controller import SafetyController
from smartdialer.store import InMemoryStore


@dataclass
class ScenarioSpec:
    name: str
    answer_probability: float
    avg_talk_seconds: float
    description: str


SCENARIOS: list[ScenarioSpec] = [
    ScenarioSpec("A_hot_short", 0.45, 90.0, "High answer rate, short talk time (hot leads, quick calls)"),
    ScenarioSpec("B_hot_long", 0.45, 300.0, "High answer rate, long talk time (hot leads, long conversations)"),
    ScenarioSpec("C_cold_short", 0.15, 90.0, "Low answer rate, short talk time (cold leads, quick calls)"),
    ScenarioSpec("D_cold_long", 0.15, 300.0, "Low answer rate, long talk time (cold leads, long conversations)"),
]


@dataclass
class ScenarioResult:
    scenario: str
    pacer: str
    provider: str
    ticks: int
    simulated_seconds: float
    num_agents: int
    calls_initiated: int
    calls_connected: int
    calls_completed: int
    calls_failed: int
    calls_abandoned: int
    abandon_rate: float
    talk_time_utilization: float
    decisions_by_action: dict
    final_agent_states: dict


def _build_campaign(
    spec: ScenarioSpec,
    pacer,
    provider_name: str,
    provider,
    num_agents: int,
    num_borrowers: int,
    tick_seconds: float,
    time_scale: float,
) -> tuple[Campaign, InMemoryStore, Metrics]:
    store = InMemoryStore()
    for i in range(num_agents):
        store.add_agent(Agent(agent_id=f"agent-{i}", state=AgentState.AVAILABLE))
    for i in range(num_borrowers):
        store.add_borrower(Borrower(borrower_id=f"b-{i}", phone="9000000000", campaign_id=spec.name))

    providers = {provider_name: provider}
    metrics = Metrics()
    allocator = CallAllocator(store, providers, time_scale=time_scale, setup_timeout_seconds=6.0, wrap_seconds=8.0)
    config = CampaignConfig(
        campaign_id=spec.name,
        provider_name=provider_name,
        answer_probability=spec.answer_probability,
        avg_talk_seconds=spec.avg_talk_seconds,
        tick_seconds=tick_seconds,
    )
    campaign = Campaign(config, store, providers, pacer, SafetyController(), allocator, metrics)
    return campaign, store, metrics


async def run_scenario(
    spec: ScenarioSpec,
    pacer_name: str,
    provider_name: str,
    *,
    num_agents: int = 20,
    num_borrowers: int = 400,
    num_ticks: int = 40,
    tick_seconds: float = 5.0,
    time_scale: float = 0.01,
    seed: int = 42,
) -> ScenarioResult:
    pacer = ProgressivePacer() if pacer_name == "progressive" else PredictivePacer()
    if provider_name == "provider_a":
        provider = ProviderA(time_scale=time_scale, seed=seed)
    else:
        provider = ProviderB(
            time_scale=time_scale,
            seed=seed,
            timeout_rate=0.08,
            duplicate_rate=0.2,
            reorder_rate=0.2,
            setup_failure_rate=0.08,
        )

    campaign, store, metrics = _build_campaign(spec, pacer, provider_name, provider, num_agents, num_borrowers, tick_seconds, time_scale)
    await campaign.run(num_ticks=num_ticks, time_scale=time_scale)

    simulated_seconds = num_ticks * tick_seconds
    agents = store.list_agents()
    total_talk = sum(a.total_talk_seconds for a in agents)
    # "Talk-time utilization": fraction of total agent-seconds spent
    # actually talking to a connected borrower. A standard, conservative
    # occupancy proxy - it does not credit dialing/ringing/wrap-up time, so
    # it is directly comparable across scenarios and pacers without needing
    # a full agent-state time series.
    utilization = total_talk / (num_agents * simulated_seconds) if simulated_seconds > 0 else 0.0

    answered_total = metrics.calls_connected + metrics.calls_abandoned
    abandon_rate = metrics.calls_abandoned / answered_total if answered_total > 0 else 0.0

    decisions_by_action: dict[str, int] = {}
    for d in metrics.decision_log:
        decisions_by_action[d.action] = decisions_by_action.get(d.action, 0) + 1

    final_states: dict[str, int] = {}
    for a in agents:
        final_states[a.state.value] = final_states.get(a.state.value, 0) + 1

    return ScenarioResult(
        scenario=spec.name,
        pacer=pacer_name,
        provider=provider_name,
        ticks=campaign.ticks_run,
        simulated_seconds=simulated_seconds,
        num_agents=num_agents,
        calls_initiated=metrics.calls_initiated,
        calls_connected=metrics.calls_connected,
        calls_completed=metrics.calls_completed,
        calls_failed=metrics.calls_failed,
        calls_abandoned=metrics.calls_abandoned,
        abandon_rate=abandon_rate,
        talk_time_utilization=utilization,
        decisions_by_action=decisions_by_action,
        final_agent_states=final_states,
    )


async def run_full_matrix(**kwargs) -> list[ScenarioResult]:
    """Every scenario x every pacer x every provider - the full comparison
    grid used for the submission's simulation report."""
    results = []
    for spec in SCENARIOS:
        for pacer_name in ("progressive", "predictive"):
            for provider_name in ("provider_a", "provider_b"):
                results.append(await run_scenario(spec, pacer_name, provider_name, **kwargs))
    return results


def format_report(results: list[ScenarioResult]) -> str:
    header = (
        f"{'scenario':<14}{'pacer':<12}{'provider':<12}{'init':>6}{'conn':>6}{'comp':>6}"
        f"{'fail':>6}{'aband':>7}{'aband%':>8}{'util%':>8}"
    )
    lines = [header, "-" * len(header)]
    for r in results:
        lines.append(
            f"{r.scenario:<14}{r.pacer:<12}{r.provider:<12}{r.calls_initiated:>6}{r.calls_connected:>6}"
            f"{r.calls_completed:>6}{r.calls_failed:>6}{r.calls_abandoned:>7}"
            f"{r.abandon_rate * 100:>7.1f}%{r.talk_time_utilization * 100:>7.1f}%"
        )
    return "\n".join(lines)
