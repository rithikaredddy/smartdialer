"""Entry point for the scenario simulation report.

    python -m simulation.run_simulation

Runs every scenario (A/B/C/D) against both pacers and both providers (see
smartdialer/simulation.py for the full matrix definition), prints a summary
table, writes it to simulation/results/report.txt, and renders a utilization
+ abandon-rate comparison chart to simulation/results/utilization.png.
"""
from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from smartdialer.simulation import format_report, run_full_matrix  # noqa: E402


def _plot(results, out_path: str) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    scenarios = sorted({r.scenario for r in results})
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))

    for provider in ("provider_a", "provider_b"):
        for pacer, marker in (("progressive", "o"), ("predictive", "s")):
            xs, ys_util, ys_aband = [], [], []
            for i, scen in enumerate(scenarios):
                match = [r for r in results if r.scenario == scen and r.pacer == pacer and r.provider == provider]
                if not match:
                    continue
                xs.append(i)
                ys_util.append(match[0].talk_time_utilization * 100)
                ys_aband.append(match[0].abandon_rate * 100)
            label = f"{pacer}/{provider}"
            axes[0].plot(xs, ys_util, marker=marker, label=label)
            axes[1].plot(xs, ys_aband, marker=marker, label=label)

    axes[0].set_title("Talk-time utilization by scenario")
    axes[0].set_ylabel("Utilization %")
    axes[1].set_title("Abandon rate by scenario")
    axes[1].set_ylabel("Abandon rate %")
    for ax in axes:
        ax.set_xticks(range(len(scenarios)))
        ax.set_xticklabels(scenarios, rotation=20, ha="right")
        ax.legend(fontsize=7)
        ax.grid(alpha=0.3)

    fig.tight_layout()
    fig.savefig(out_path, dpi=130)


def main() -> None:
    results = asyncio.run(run_full_matrix())
    report = format_report(results)
    print(report)

    out_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")
    os.makedirs(out_dir, exist_ok=True)

    with open(os.path.join(out_dir, "report.txt"), "w") as f:
        f.write(report + "\n")

    try:
        _plot(results, os.path.join(out_dir, "utilization.png"))
        print(f"\nWrote {out_dir}/report.txt and {out_dir}/utilization.png")
    except Exception as e:  # matplotlib backend issues shouldn't fail the whole report
        print(f"\nWrote {out_dir}/report.txt (chart skipped: {e})")


if __name__ == "__main__":
    main()
