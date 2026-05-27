# eventstats

[![CI](https://github.com/alizoj/python/actions/workflows/ci.yml/badge.svg)](https://github.com/alizoj/python/actions/workflows/ci.yml)

A small CLI for summarizing latency and error metrics from JSON-lines event
logs - the format most services dump to disk or ship to stdout.

Point it at one or more files (plain or gzipped) or pipe a stream in, and it
prints request counts, error rate, and latency percentiles as JSON.

## Usage

```bash
# from stdin
cat access.jsonl | python eventstats.py -

# gzipped files, processed concurrently
python eventstats.py logs/2026-05-*.jsonl.gz

# custom field names
python eventstats.py app.jsonl --latency-field rt_ms --status-field code
```

Each input line is expected to be a JSON object, e.g.:

```json
{"status": 200, "duration_ms": 47, "path": "/api/users"}
```

Blank and malformed lines are skipped by default (logs always have a few
truncated lines at the tail). Pass `--strict` to fail on them instead.

## Example

```console
$ printf '{"status":200,"duration_ms":12}
{"status":500,"duration_ms":340}
broken line
{"status":200,"duration_ms":47}
' | python eventstats.py -
{
  "events": 3,
  "latency_samples": 3,
  "error_rate": 0.3333,
  "latency_ms": {
    "mean": 133.0,
    "p50": 47.0,
    "p95": 310.7,
    "p99": 334.14,
    "max": 340.0
  },
  "by_status": {
    "200": 2,
    "500": 1
  }
}
```

The output is valid JSON, so it pipes cleanly into `jq` or a dashboard:

```bash
python eventstats.py logs/*.gz | jq '.latency_ms.p99'
```

### CSV output

`--format csv` flattens the same summary into `metric,value` rows - handy for
loading into a spreadsheet or a metrics store:

```console
$ python eventstats.py app.jsonl --format csv
metric,value
events,3
latency_samples,3
error_rate,0.3333
latency_ms.mean,133.0
latency_ms.p50,47.0
latency_ms.p95,310.7
latency_ms.p99,334.14
latency_ms.max,340.0
by_status.200,2
by_status.500,1
```

## Options

| Flag | Default | Description |
|------|---------|-------------|
| `paths` | `-` (stdin) | input files (`.jsonl` / `.gz`) or `-` for stdin |
| `--latency-field` | `duration_ms` | event key holding latency in ms |
| `--status-field` | `status` | event key holding the status code |
| `-f`, `--format` | `json` | output format: `json` or `csv` |
| `-j`, `--workers` | `4` | max files read concurrently |
| `--strict` | off | fail on malformed lines instead of skipping |
| `-v`, `--verbose` | off | log skipped/retried events to stderr |

## Notes

- Multiple files are read on a thread pool - the work is I/O-bound, so threads
  are the right tool here. For genuinely CPU-bound parsing you'd reach for
  `ProcessPoolExecutor` instead.
- Latency samples are held in memory, which is fine into the millions-of-lines
  range. For unbounded streams, swap the sample list for a reservoir sample or
  t-digest; the public API stays the same.

## Install

Stdlib only - no runtime dependencies. Install it to get the `eventstats`
command on your `PATH`:

```bash
pip install .
eventstats logs/*.jsonl.gz
```

Or run it straight from the source file without installing, as in the examples
above (`python eventstats.py ...`).

## Tests

```bash
pip install -e ".[dev]"
pytest
```
