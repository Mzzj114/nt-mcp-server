"""Offline regression coverage for response budgets shared with live sampling."""

import json

import pytest

from nt_mcp_server import nt_query_recording


def query(tmp_path, values, output, **kwargs):
    with (tmp_path / "budget.ndjson").open("w", encoding="utf-8") as stream:
        for i, row in enumerate(values, 1):
            for topic, value in row.items():
                event = {"time": float(i), "topic": "/test/" + topic, "value": value}
                stream.write(json.dumps(event) + "\n")
    result = nt_query_recording(
        prefixes=["/test/"], output_dir=str(tmp_path), output=output,
        window_gap_seconds=0.5, limit=5000, **kwargs,
    )
    assert len(json.dumps(result)) <= 60_000
    return result


def test_summary_budgets_final_statistics_only(tmp_path):
    values = [{"a": [i] * 1000, "b": i, "z": -i} for i in range(40)]
    result = query(tmp_path, values, "summary")
    assert result["rows"] == result["total_rows"] == 120
    assert result["truncated"] is False
    assert [result["topics"][f"/test/{k}"]["count"] for k in "abz"] == [40] * 3
    assert result["topics"]["/test/z"]["mean"] == -19.5


def test_summary_omits_oversized_topic_and_accounts_for_its_rows(tmp_path):
    result = query(tmp_path, [{"a": 1, "z": 2}, {"a": "x" * 60_000}], "summary")
    assert set(result["topics"]) == {"/test/z"}
    assert result["topics"]["/test/z"]["count"] == result["rows"] == 1
    assert result["total_rows"] == 3
    assert result["truncated"] is result["topics_truncated"] is True
    assert result["topics_dropped"] == 1


def test_summary_omits_topics_without_a_row_allocation(tmp_path):
    result = query(tmp_path, [{"a": 1, "b": 2, "z": 3}] * 4, "summary", max_rows=2)
    assert [stats["count"] for stats in result["topics"].values()] == [1, 1]
    assert result["topics_truncated"] is True
    assert result["topics_dropped"] == 1
    assert result["rows"] == 2 and result["total_rows"] == 12


@pytest.mark.parametrize("output", ["summary", "samples", "windows"])
def test_total_row_budget_shares_rows_and_redistributes_spare_capacity(tmp_path, output):
    values = [{"a": i, "b": i} for i in range(10)]
    values[0]["z"] = 1
    result = query(tmp_path, values, output, max_rows=7)
    assert result["rows"] == 7 and result["total_rows"] == 21
    assert result["truncated"] is True
    for name, count in zip("abz", [3, 3, 1]):
        rows = result["topics"]["/test/" + name]
        if output == "summary":
            assert rows["count"] == count
        else:
            field = "start" if output == "windows" else "time"
            assert [row[field] for row in rows] == list(range(1, count + 1))


@pytest.mark.parametrize("output", ["samples", "windows"])
def test_character_budget_shares_rows_across_topics(tmp_path, output):
    values = [{"a": i, "z": i} for i in range(2000)]
    result = query(tmp_path, values, output)
    first, last = (result["topics"][name] for name in ("/test/a", "/test/z"))
    assert abs(len(first) - len(last)) <= 1
    assert 0 < result["rows"] == len(first) + len(last) < result["total_rows"] == 4000
    assert result["truncated"] is True
    field = "start" if output == "windows" else "time"
    for rows in (first, last):
        assert [row[field] for row in rows] == list(range(1, len(rows) + 1))
