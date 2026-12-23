"""scripts/check.py must never report success when a check failed."""

from __future__ import annotations

import importlib.util

from harness.sqlfiles import ROOT

spec = importlib.util.spec_from_file_location("check", ROOT / "scripts" / "check.py")
check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check)


def test_failed_checks_are_named_and_their_output_is_shown(monkeypatch, capfd):
    monkeypatch.setattr(check, "command", lambda arguments: [check.sys.executable, "-c", *arguments])
    checks = {"good": ["print('quiet')"], "bad": ["print('the reason'); raise SystemExit(3)"]}
    assert check.run_all(checks) == ["bad"]
    output = capfd.readouterr().out
    assert "ok     good" in output and "FAILED bad" in output
    assert "the reason" in output and "quiet" not in output
