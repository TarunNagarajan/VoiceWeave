import asyncio

from voiceweave.benchmark import scenario_b02, scenario_b03, scenario_b07, scenario_b08


def test_barge_in_and_false_start_scenarios(tmp_path):
    b02 = asyncio.run(scenario_b02(tmp_path / "b02.sqlite3", 7))
    b03 = asyncio.run(scenario_b03(tmp_path / "b03.sqlite3", 7))
    assert b02["passed"] and b02["stale_audio_sent"] == 0
    assert b03["passed"] and not b03["cancelled"]


def test_duplicate_and_unknown_tool_scenarios(tmp_path):
    b07 = asyncio.run(scenario_b07(tmp_path / "b07.sqlite3", 7))
    b08 = asyncio.run(scenario_b08(tmp_path / "b08.sqlite3", 7))
    assert b07["passed"] and b07["mutation_executions"] == 1
    assert b08["passed"] and b08["owner"] == "HANDOFF_PENDING"
