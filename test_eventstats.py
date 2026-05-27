"""Tests for eventstats. Run with: pytest -q"""
import gzip
import io
import json

import pytest

from eventstats import (
    Aggregator,
    _percentile,
    main,
    open_source,
    parse_events,
    process_files,
    retry,
    write_summary,
)


def test_parse_events_skips_blank_and_malformed():
    lines = [
        '{"status": 200}',
        "",
        "   ",
        "{not json}",
        '{"status": 500}',
    ]
    events = list(parse_events(lines))
    assert events == [{"status": 200}, {"status": 500}]


def test_parse_events_strict_raises_on_bad_line():
    with pytest.raises(json.JSONDecodeError):
        list(parse_events(['{"ok": true}', "broken"], strict=True))


def test_parse_events_strict_rejects_non_objects():
    with pytest.raises(ValueError):
        list(parse_events(["[1, 2, 3]"], strict=True))


@pytest.mark.parametrize(
    "pct, expected",
    [
        (0, 1.0),
        (50, 5.5),     # midpoint of 1..10 with interpolation
        (100, 10.0),
    ],
)
def test_percentile_interpolation(pct, expected):
    data = [float(i) for i in range(1, 11)]  # already sorted
    assert _percentile(data, pct) == pytest.approx(expected)


def test_percentile_handles_empty_and_single():
    assert _percentile([], 95) == 0.0
    assert _percentile([42.0], 95) == 42.0


def test_aggregator_counts_and_error_rate():
    agg = Aggregator()
    for status in (200, 200, 404, 500):
        agg.add({"status": status, "duration_ms": 10})
    assert agg.total == 4
    assert agg.error_rate == pytest.approx(0.5)  # 404 + 500 out of 4


def test_aggregator_ignores_non_numeric_latency_and_bools():
    agg = Aggregator()
    agg.add({"duration_ms": "slow"})   # string -> ignored
    agg.add({"duration_ms": True})     # bool is an int subclass -> ignored
    agg.add({"duration_ms": 12})
    stats = agg.latency()
    assert stats.count == 1
    assert stats.mean == 12.0


def test_aggregator_merge_is_associative_enough():
    a, b = Aggregator(), Aggregator()
    a.add({"status": 200, "duration_ms": 1})
    b.add({"status": 500, "duration_ms": 3})
    a.merge(b)
    assert a.total == 2
    assert a.latency().mean == pytest.approx(2.0)
    assert a.error_rate == pytest.approx(0.5)


def test_retry_succeeds_after_transient_failures():
    calls = {"n": 0}

    @retry(times=3, delay=0)
    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise ConnectionError("nope")
        return "ok"

    assert flaky() == "ok"
    assert calls["n"] == 3


def test_retry_gives_up_and_reraises():
    @retry(times=2, delay=0, exceptions=(ValueError,))
    def always_bad():
        raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        always_bad()


def test_open_source_reads_plain_and_gzip(tmp_path):
    plain = tmp_path / "a.jsonl"
    plain.write_text('{"status": 200}\n', encoding="utf-8")
    with open_source(plain) as lines:
        assert list(parse_events(lines)) == [{"status": 200}]

    gz = tmp_path / "b.jsonl.gz"
    with gzip.open(gz, "wt", encoding="utf-8") as f:
        f.write('{"status": 503}\n')
    with open_source(gz) as lines:
        assert list(parse_events(lines)) == [{"status": 503}]


def test_write_summary_csv_flattens_nested_metrics():
    summary = {
        "events": 3,
        "error_rate": 0.3333,
        "latency_ms": {"p50": 47.0, "p99": 334.14},
        "by_status": {"200": 2, "500": 1},
    }
    out = io.StringIO()
    write_summary(summary, "csv", out)
    rows = out.getvalue().splitlines()
    assert rows[0] == "metric,value"
    assert "latency_ms.p50,47.0" in rows
    assert "by_status.200,2" in rows
    assert "events,3" in rows


def test_write_summary_json_roundtrips():
    summary = {"events": 1, "latency_ms": {"p50": 5.0}}
    out = io.StringIO()
    write_summary(summary, "json", out)
    assert json.loads(out.getvalue()) == summary


def test_main_csv_output(tmp_path, capsys):
    path = tmp_path / "log.jsonl"
    path.write_text(
        '{"status":200,"duration_ms":10}\n{"status":500,"duration_ms":20}\n',
        encoding="utf-8",
    )
    rc = main([str(path), "--format", "csv"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "metric,value" in out
    assert "events,2" in out


def test_process_files_merges_multiple_sources(tmp_path):
    files = []
    for i, status in enumerate((200, 500, 200)):
        p = tmp_path / f"log{i}.jsonl"
        p.write_text(json.dumps({"status": status, "duration_ms": 100}) + "\n",
                     encoding="utf-8")
        files.append(p)

    agg = process_files(files, workers=2)
    summary = agg.summary()
    assert summary["events"] == 3
    assert summary["error_rate"] == pytest.approx(1 / 3, abs=1e-4)
    assert summary["by_status"]["200"] == 2
