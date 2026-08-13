import asyncio

from voiceweave.benchmark import run_conformance


def test_all_independent_conformance_scenarios(tmp_path):
    results = asyncio.run(run_conformance(31, tmp_path / "conformance"))
    assert [result["id"] for result in results] == [f"B{index:02d}" for index in range(1, 15)]
    assert all(result.get("fault") or result["id"] == "B01" for result in results)
    assert all(result["passed"] for result in results), results
