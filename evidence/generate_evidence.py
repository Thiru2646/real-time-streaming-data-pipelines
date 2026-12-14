"""Generate evidence diagrams for the Real-Time Streaming project.

Produces, in this folder:
    01-architecture.png        production architecture diagram
    02-pipeline-flow.png       processing-stage flow (validate→DLQ/dedupe→window)
    03-throughput-latency.png  throughput + disposition chart from a real
                               run of the Python simulation
    04-test-results.png        unit-test results summary
    test-output.txt            captured unittest output

All data shown is from the simulated event stream in ../src — it is not
live production data. Run from the project root:

    python evidence/generate_evidence.py
"""

import os
import subprocess
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

from event_producer import SimulatedEventProducer
from stream_processor import StreamProcessor

HERE = os.path.dirname(os.path.abspath(__file__))
NAVY = "#0f2a4a"
TEAL = "#0e7c86"
AMBER = "#e8a33d"
GREY = "#5b6b7a"
LIGHT = "#eef3f7"


def box(ax, x, y, w, h, title, body, face=LIGHT, edge=NAVY, title_color=NAVY):
    ax.add_patch(
        FancyBboxPatch(
            (x, y), w, h,
            boxstyle="round,pad=0.02,rounding_size=0.04",
            facecolor=face, edgecolor=edge, linewidth=1.4,
        )
    )
    ax.text(x + w / 2, y + h - 0.09, title, ha="center", va="top",
            fontsize=10.5, fontweight="bold", color=title_color)
    ax.text(x + w / 2, y + h - 0.30, body, ha="center", va="top",
            fontsize=8.2, color="#24313d", linespacing=1.45)


def arrow(ax, x1, y1, x2, y2, color=TEAL, style="-"):
    ax.add_patch(
        FancyArrowPatch(
            (x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=15,
            linewidth=1.6, color=color, linestyle=style,
            shrinkA=2, shrinkB=2,
        )
    )


def architecture_diagram():
    fig, ax = plt.subplots(figsize=(12.5, 6.4))
    ax.set_xlim(0, 12.5)
    ax.set_ylim(0, 6.4)
    ax.axis("off")
    ax.text(6.25, 6.15, "Real-Time Streaming & Data Engineering Pipelines — Production Architecture (Design)",
            ha="center", fontsize=13, fontweight="bold", color=NAVY)
    ax.text(6.25, 5.82, "Kafka + Spark Structured Streaming on AWS  •  demo data in this project is simulated",
            ha="center", fontsize=9.5, color=GREY)

    # Sources
    box(ax, 0.2, 4.0, 2.1, 1.35, "IoT Sensors", "temperature\nhumidity\nvibration")
    box(ax, 0.2, 2.45, 2.1, 1.35, "Clickstream", "page views\nclicks\npurchases")
    box(ax, 0.2, 0.9, 2.1, 1.35, "Transactions", "card payments\namounts\nmerchants")
    # Kafka
    box(ax, 3.0, 2.2, 2.2, 2.2, "Apache Kafka", "topics per source\nschema registry\nexactly-once producers\n(AWS MSK)", face="#e3f0f2", edge=TEAL)
    # Spark
    box(ax, 5.9, 2.2, 2.5, 2.2, "Spark Streaming", "Structured Streaming\nvalidate → DLQ\ndeduplicate (exactly-once)\n1-min event-time windows\nwatermark: 2 min late data", face="#e3f0f2", edge=TEAL)
    # Serving
    box(ax, 9.1, 4.15, 3.1, 1.2, "Delta Lake (S3)", "bronze → silver → gold\nwindowed aggregates")
    box(ax, 9.1, 2.75, 3.1, 1.2, "Snowflake + dbt", "BI serving layer\ntested transformations")
    box(ax, 9.1, 1.35, 3.1, 1.2, "Live Dashboards", "throughput • latency\ndata-quality score", face="#fdf3e3", edge=AMBER)
    # DLQ + orchestration
    box(ax, 5.9, 0.55, 2.5, 1.25, "Dead-Letter Queue", "invalid events + reason codes\ninspect, fix, replay", face="#fdecec", edge="#b5443c")
    box(ax, 3.0, 0.55, 2.2, 1.25, "Airflow", "orchestration\nbackfills • quality checks")

    for y in (4.67, 3.12, 1.57):
        arrow(ax, 2.3, y, 3.0, 3.3)
    arrow(ax, 5.2, 3.3, 5.9, 3.3)
    arrow(ax, 8.4, 3.9, 9.1, 4.7)
    arrow(ax, 8.4, 3.3, 9.1, 3.35)
    arrow(ax, 8.4, 2.7, 9.1, 1.95)
    arrow(ax, 7.15, 2.2, 7.15, 1.8, color="#b5443c", style="--")
    arrow(ax, 4.1, 1.8, 4.1, 2.2, color=GREY, style="--")

    fig.tight_layout()
    fig.savefig(os.path.join(HERE, "01-architecture.png"), dpi=160)
    plt.close(fig)


def pipeline_flow_diagram():
    fig, ax = plt.subplots(figsize=(12.5, 4.6))
    ax.set_xlim(0, 12.5)
    ax.set_ylim(0, 4.6)
    ax.axis("off")
    ax.text(6.25, 4.35, "Processing Stages — Every Event, Exactly One Disposition",
            ha="center", fontsize=13, fontweight="bold", color=NAVY)

    stages = [
        ("1. INGEST", "normalise to\ncommon envelope"),
        ("2. VALIDATE", "schema, types,\nranges, enums"),
        ("3. DEDUPLICATE", "event_id seen?\ndrop repeat"),
        ("4. WATERMARK", "too late?\ndrop + count"),
        ("5. AGGREGATE", "1-min event-time\nwindows"),
        ("6. SERVE", "Delta Lake /\ndashboards"),
    ]
    x = 0.25
    for title, body in stages:
        box(ax, x, 2.1, 1.85, 1.5, title, body, face="#e3f0f2", edge=TEAL)
        if x > 0.25:
            arrow(ax, x - 0.22, 2.85, x, 2.85)
        x += 2.07

    box(ax, 2.3, 0.35, 2.6, 1.15, "Dead-Letter Queue", "rejected + reason code", face="#fdecec", edge="#b5443c")
    arrow(ax, 3.2, 2.1, 3.4, 1.5, color="#b5443c", style="--")
    ax.text(6.25, 1.55, "invalid", fontsize=8.5, color="#b5443c", ha="center")
    box(ax, 7.6, 0.35, 3.4, 1.15, "Quality Counters", "received • valid • rejected • duplicates • late", face="#fdf3e3", edge=AMBER)

    fig.tight_layout()
    fig.savefig(os.path.join(HERE, "02-pipeline-flow.png"), dpi=160)
    plt.close(fig)


def simulation_charts():
    """Run the real Python simulation and chart what actually happened."""
    producer = SimulatedEventProducer(seed=42)
    processor = StreamProcessor(window_seconds=60, allowed_lateness_seconds=120)

    # 10 virtual minutes at 50 events/second, sampled per virtual second.
    per_second_accepted = []
    per_second_total = []
    events = list(producer.stream(30_000, start_time=1_700_000_040.0,
                                   events_per_second=50.0))
    bucket_accepted = bucket_total = 0
    for i, event in enumerate(events):
        disposition = processor.process(event)
        bucket_total += 1
        if disposition == "accepted":
            bucket_accepted += 1
        if (i + 1) % 50 == 0:
            per_second_accepted.append(bucket_accepted)
            per_second_total.append(bucket_total)
            bucket_accepted = bucket_total = 0

    summary = processor.summary()

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.5, 4.8),
                                   gridspec_kw={"width_ratios": [1.7, 1]})
    seconds = range(1, len(per_second_total) + 1)
    ax1.fill_between(seconds, per_second_total, color=LIGHT, step="mid",
                     label="events received / s")
    ax1.plot(seconds, per_second_accepted, color=TEAL, linewidth=1.4,
             label="events accepted / s")
    ax1.set_xlabel("Virtual time (seconds)")
    ax1.set_ylabel("Events per second")
    ax1.set_title("Simulated Throughput — 30,000 events, 10 virtual minutes",
                  fontsize=11, fontweight="bold", color=NAVY)
    ax1.legend(fontsize=8.5, loc="lower left")
    ax1.grid(alpha=0.25)

    labels = ["Accepted", "Rejected\n(DLQ)", "Duplicates", "Late\ndropped"]
    values = [summary["valid"], summary["rejected"],
              summary["duplicates"], summary["late_dropped"]]
    colors = [TEAL, "#b5443c", AMBER, GREY]
    bars = ax2.bar(labels, values, color=colors)
    ax2.set_title(f"Event Dispositions\n(data-quality score {summary['quality_score_pct']}%)",
                  fontsize=11, fontweight="bold", color=NAVY)
    ax2.grid(axis="y", alpha=0.25)
    for bar, value in zip(bars, values):
        ax2.text(bar.get_x() + bar.get_width() / 2, value + 350,
                 f"{value:,}", ha="center", fontsize=9, fontweight="bold")
    ax2.set_ylim(0, max(values) * 1.18)

    fig.tight_layout()
    fig.savefig(os.path.join(HERE, "03-throughput-latency.png"), dpi=160)
    plt.close(fig)
    return summary


def test_results_image():
    root = os.path.join(HERE, "..")
    proc = subprocess.run(
        [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
        cwd=root, capture_output=True, text=True,
    )
    output = (proc.stdout + proc.stderr).strip()
    with open(os.path.join(HERE, "test-output.txt"), "w") as fh:
        fh.write(output + "\n")

    lines = [ln for ln in output.splitlines() if "..." in ln or ln.startswith("Ran") or ln == "OK"]
    fig, ax = plt.subplots(figsize=(12.5, 0.55 * len(lines) + 1.6))
    ax.axis("off")
    ax.text(0.01, 0.97, "Unit Test Results — tests/test_stream_processor.py",
            fontsize=13, fontweight="bold", color=NAVY, va="top",
            transform=ax.transAxes)
    y = 0.88
    for line in lines:
        colour = "#1c7a3d" if line.endswith("ok") or line == "OK" else "#24313d"
        ax.text(0.01, y, line, fontsize=9.5, family="monospace",
                color=colour, va="top", transform=ax.transAxes)
        y -= 0.85 / max(len(lines), 1)
    fig.savefig(os.path.join(HERE, "04-test-results.png"), dpi=160,
                bbox_inches="tight")
    plt.close(fig)
    return output


if __name__ == "__main__":
    architecture_diagram()
    pipeline_flow_diagram()
    summary = simulation_charts()
    print("Simulation summary:", summary)
    print(test_results_image())
    print("Evidence written to", HERE)
