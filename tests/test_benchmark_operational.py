from voiceweave.benchmark import run_operational


def test_operational_load_retains_trace_and_cleans_tasks(tmp_path):
    result = run_operational(31, tmp_path / "operational", levels=(1,), turns=1)

    assert result["passed"]
    level = result["levels"][0]
    assert level["turn_samples"]["sample_count"] == 1
    assert level["trace"]["verification"]["ok"]
    assert level["trace"]["replay"]["ok"]
    assert level["task_telemetry"]["delta"] == 0
    assert level["task_telemetry"]["actor_children_after"] == 0
