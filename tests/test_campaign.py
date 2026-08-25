from smartdialer.call_allocator import CallAllocator
from smartdialer.campaign import Campaign, CampaignConfig
from smartdialer.metrics import Metrics
from smartdialer.models import Agent, AgentState, Borrower
from smartdialer.pacing.predictive import PredictivePacer
from smartdialer.pacing.progressive import ProgressivePacer
from smartdialer.providers.provider_a import ProviderA
from smartdialer.safety_controller import SafetyController
from smartdialer.store import InMemoryStore


def _campaign(pacer, num_agents=8, num_borrowers=150, provider_name="A", seed=1):
    store = InMemoryStore()
    for i in range(num_agents):
        store.add_agent(Agent(agent_id=f"agent-{i}", state=AgentState.AVAILABLE))
    for i in range(num_borrowers):
        store.add_borrower(Borrower(borrower_id=f"b-{i}", phone="9000000000", campaign_id="camp1"))
    providers = {provider_name: ProviderA(time_scale=0.02, setup_failure_rate=0.02, seed=seed)}
    metrics = Metrics()
    allocator = CallAllocator(store, providers, time_scale=0.02, setup_timeout_seconds=6.0, wrap_seconds=2.0)
    config = CampaignConfig(campaign_id="camp1", provider_name=provider_name, answer_probability=0.4, avg_talk_seconds=60.0, tick_seconds=3.0)
    campaign = Campaign(config, store, providers, pacer, SafetyController(), allocator, metrics)
    return campaign, store, metrics


class TestCampaignTickLoop:
    async def test_every_dial_passes_through_safety_controller(self):
        """There is no direct call_allocator invocation anywhere in this
        module except the one inside tick(), and it is always fed
        decision.approved_calls (the Safety Controller's output), never
        request.requested_calls (the pacer's raw output) - assert the
        decision log reflects a real, non-bypassed review on every tick."""
        campaign, store, metrics = _campaign(ProgressivePacer())
        campaign.tick()
        assert len(metrics.decision_log) == 1
        entry = metrics.decision_log[0]
        assert entry.action in ("approved", "reduced", "rejected", "fallback_progressive")
        # progressive requests exactly available_agents, and with a fresh
        # campaign that always fits under the ceiling, so it should be
        # approved as-is on the very first tick.
        assert entry.approved == entry.requested

    async def test_predictive_campaign_runs_and_drains_cleanly(self):
        campaign, store, metrics = _campaign(PredictivePacer())
        await campaign.run(num_ticks=10, time_scale=0.02)

        assert campaign.ticks_run == 10
        assert campaign.outstanding_calls == 0
        assert metrics.calls_initiated > 0
        # every agent must have made it back to AVAILABLE once all calls drained
        assert all(a.state == AgentState.AVAILABLE for a in store.list_agents())

    async def test_progressive_campaign_never_abandons_a_call(self):
        """Structural guarantee: progressive mode reserves the agent before
        dialing, so calls_abandoned must stay at zero regardless of how many
        ticks run."""
        campaign, store, metrics = _campaign(ProgressivePacer())
        await campaign.run(num_ticks=10, time_scale=0.02)
        assert metrics.calls_abandoned == 0

    async def test_snapshot_reflects_live_store_state(self):
        campaign, store, metrics = _campaign(ProgressivePacer(), num_agents=5)
        snap = campaign.build_snapshot()
        assert snap.available_agents == 5
        assert snap.connected_agents == 0
