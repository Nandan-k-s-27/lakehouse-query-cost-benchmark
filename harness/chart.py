"""One chart per session: median and middle half of the runs, before and after tuning."""

from __future__ import annotations

import textwrap
from pathlib import Path

from harness.report import Session, _seconds
from harness.sqlfiles import QUERY_IDS

COLORS = ("#257de0", "#f47230")  # first two categorical slots of the validated palette
INK, MUTED, GRID, SURFACE = "#191919", "#666666", "#e7e7e7", "#ffffff"


class NothingToPlot(ValueError):
    """No query has a published time for both designs."""


def draw(session: Session, path: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    context = session.context
    designs = (context["baseline"], context["tuned"])
    queries = [q for q in QUERY_IDS if all(session.cell(d, q).time for d in designs)]
    if not queries:
        raise NothingToPlot(f"{session.name}: no plottable queries in session")
    omitted = [q for q in QUERY_IDS if q not in queries]

    footer_parts = []
    if context.get("note"):
        footer_parts.append(f"Note: {context['note']}")
    if omitted:
        footer_parts.append(f"Omitted (incomplete/failed): {', '.join(omitted)}")
    footer_lines = [line for part in footer_parts for line in textwrap.wrap(part, width=96)]
    footer_height = 0.22 * len(footer_lines)

    plt.rcParams.update({"font.family": "sans-serif", "font.size": 10, "svg.hashsalt": session.name})
    figure, axis = plt.subplots(figsize=(8, 0.62 * len(queries) + 2.1 + footer_height), facecolor=SURFACE)
    axis.set_facecolor(SURFACE)
    max_q3 = 0.0
    for row, query in enumerate(queries):
        for design, color, offset in zip(designs, COLORS, (-0.16, 0.16), strict=True):
            time = session.cell(design, query).time
            max_q3 = max(max_q3, time.q3)
            y = row + offset
            axis.plot([time.q1, time.q3], [y, y], color=color, linewidth=2, solid_capstyle="round", zorder=2)
            axis.plot(
                time.median,
                y,
                "o",
                color=color,
                markersize=8,
                markeredgecolor=SURFACE,
                markeredgewidth=1.5,
                zorder=3,
                label=design if row == 0 else None,
            )
            axis.annotate(
                _seconds(time.median),
                (time.q3, y),
                xytext=(8, 0),
                textcoords="offset points",
                va="center",
                color=MUTED,
                fontsize=9,
            )
    axis.set_yticks(range(len(queries)), queries, color=INK)
    axis.set_ylim(len(queries) - 0.5, -0.5)
    axis.set_xlim(0, max_q3 * 1.18 if max_q3 > 0 else 1.0)
    axis.set_xlabel("Seconds (dot = median, line = middle half of runs)", color=MUTED)
    axis.tick_params(length=0, colors=MUTED)
    axis.grid(axis="x", color=GRID, linewidth=0.8)
    axis.set_axisbelow(True)
    for spine in axis.spines.values():
        spine.set_visible(False)
    figure.suptitle(
        f"{context['engine_version']}, {context['orders'] / 1e6:g} million orders",
        x=0.02,
        ha="left",
        color=INK,
        fontsize=12,
        fontweight="bold",
    )
    axis.set_title(
        f"{context['started_at'][:10]}, {context['compute']}, {context['region']}, "
        f"{context['measured_runs']} runs each",
        loc="left",
        color=MUTED,
        fontsize=9,
        pad=24,
    )
    axis.legend(loc="lower left", bbox_to_anchor=(0, 1.01), ncol=2, frameon=False, labelcolor=INK)
    bottom = (0.04 + footer_height / figure.get_figheight()) if footer_lines else 0.04
    figure.tight_layout(rect=(0.0, bottom, 1.0, 0.96))
    if footer_lines:
        figure.text(0.02, 0.015, "\n".join(footer_lines), ha="left", va="bottom", color=MUTED, fontsize=8.5)
    path.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(path, dpi=160, facecolor=SURFACE)
    plt.close(figure)
