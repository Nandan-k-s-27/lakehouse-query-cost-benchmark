from __future__ import annotations

import pytest

from harness.chart import draw
from harness.report import Cell, Session, load_sessions
from harness.sqlfiles import ROOT


def _session(cells, note: str = "") -> Session:
    context = {
        "session": "test-session",
        "platform": "snowflake",
        "started_at": "2026-12-23T10:00:00+00:00",
        "orders": 1_000_000,
        "measured_runs": 7,
        "baseline": "baseline",
        "tuned": "clustered",
        "variants": {"baseline": None, "clustered": "baseline"},
        "engine_version": "Test 1",
        "region": "R",
        "compute": "X-Small",
    }
    if note:
        context["note"] = note
    return Session(context, cells)


def test_chart_draws_valid_png_from_committed_session(tmp_path):
    session = next(s for s in load_sessions(ROOT / "results/raw") if s.platform == "duckdb")
    out = tmp_path / "chart.png"
    draw(session, out)
    data = out.read_bytes()
    assert data.startswith(b"\x89PNG\r\n\x1a\n") and len(data) > 10_000


def test_chart_empty_session_raises_value_error(tmp_path):
    session = _session({("baseline", "A1"): Cell(problem="failed"), ("clustered", "A1"): Cell(problem="failed")})
    with pytest.raises(ValueError, match="no plottable queries"):
        draw(session, tmp_path / "empty.png")


def test_chart_includes_note_omitted_queries_and_sub_second_precision(monkeypatch, tmp_path):
    import matplotlib.pyplot as plt

    captured: dict[str, list[str]] = {"fig": [], "ann": []}
    original_savefig = plt.Figure.savefig

    def spy_savefig(self, *args, **kwargs):
        captured["fig"] = [t.get_text() for t in self.texts]
        captured["ann"] = [t.get_text() for ax in self.axes for t in ax.texts]
        return original_savefig(self, *args, **kwargs)

    monkeypatch.setattr(plt.Figure, "savefig", spy_savefig)
    session = _session(
        {
            ("baseline", "A1"): Cell(seconds=[0.123, 0.123, 0.123]),
            ("clustered", "A1"): Cell(seconds=[0.045, 0.045, 0.045]),
        },
        note="Laptop was busy.",
    )
    draw(session, tmp_path / "note.png")
    footer = "\n".join(captured["fig"])
    assert "Note: Laptop was busy." in footer
    assert "Omitted (incomplete/failed): A2, A3, W1, W2, J1, J2, M1" in footer
    assert "0.123" in captured["ann"] and "0.045" in captured["ann"]
