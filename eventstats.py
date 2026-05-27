#!/usr/bin/env python3
"""Aggregate latency and error metrics from JSON-lines event logs.

Reads one JSON object per line (the format most services dump to disk or
ship to stdout) and prints a compact summary: request counts, error rate,
and latency percentiles.

    $ zcat access-*.jsonl.gz | python eventstats.py -
    $ python eventstats.py logs/2026-05-*.jsonl.gz --latency-field rt_ms

Plain files, gzipped files (*.gz) and stdin ("-") are all accepted. Multiple
files are processed concurrently since the work is I/O-bound.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import logging
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import wraps
from pathlib import Path
from typing import Callable, Iterable, Iterator, Sequence, TypeVar

__all__ = [
    "Aggregator", "LatencyStats", "parse_events",
    "process_files", "retry", "write_summary",
]

log = logging.getLogger("eventstats")

F = TypeVar("F", bound=Callable[..., object])


def retry(
    times: int = 3,
    delay: float = 0.5,
    backoff: float = 2.0,
    exceptions: tuple[type[BaseException], ...] = (Exception,),
) -> Callable[[F], F]:
    """Retry a call with exponential backoff; re-raise the last error if it never succeeds.

    Handy for flaky I/O (network reads, S3, etc.). Kept generic on purpose so it
    can wrap anything, but the default `exceptions` is deliberately broad - narrow
    it at the call site when you actually know what can fail.
    """

    def decorate(fn: F) -> F:
        @wraps(fn)
        def wrapper(*args, **kwargs):
            wait = delay
            for attempt in range(1, times + 1):
                try:
                    return fn(*args, **kwargs)
                except exceptions as exc:
                    if attempt == times:
                        raise
                    log.warning(
                        "%s failed (attempt %d/%d): %s - retrying in %.1fs",
                        fn.__name__, attempt, times, exc, wait,
                    )
                    time.sleep(wait)
                    wait *= backoff

        return wrapper  # type: ignore[return-value]

    return decorate


@contextmanager
def open_source(path: str | Path | None) -> Iterator[Iterable[str]]:
    """Yield a line iterator for a file, a .gz file, or stdin ("-"/None)."""
    if path in (None, "-"):
        yield sys.stdin
        return

    p = Path(path)
    opener = gzip.open if p.suffix == ".gz" else open
    f = opener(p, "rt", encoding="utf-8")
    try:
        yield f
    finally:
        f.close()


def parse_events(lines: Iterable[str], *, strict: bool = False) -> Iterator[dict]:
    """Yield JSON objects from raw lines, skipping blanks.

    Real log files always have a few truncated or half-written lines at the
    tail, so by default we log-and-skip anything that doesn't parse. Pass
    strict=True when you'd rather blow up than silently drop data.
    """
    for n, raw in enumerate(lines, 1):
        line = raw.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            if strict:
                raise
            log.debug("skipping malformed line %d: %s", n, exc)
            continue
        if isinstance(obj, dict):
            yield obj
        elif strict:
            raise ValueError(f"line {n}: expected a JSON object, got {type(obj).__name__}")


def _percentile(values: Sequence[float], pct: float) -> float:
    """Linear-interpolated percentile. `values` must already be sorted."""
    if not values:
        return 0.0
    if len(values) == 1:
        return values[0]
    k = (len(values) - 1) * (pct / 100.0)
    lo = int(k)
    hi = min(lo + 1, len(values) - 1)
    frac = k - lo
    return values[lo] * (1 - frac) + values[hi] * frac


@dataclass(frozen=True)
class LatencyStats:
    count: int
    mean: float
    p50: float
    p95: float
    p99: float
    max: float


@dataclass
class Aggregator:
    """Single-pass collector for one event stream.

    Latency samples are kept in memory. That's fine for the millions-of-lines
    range we actually see; if a stream gets pathological, swap `_latencies` for
    a reservoir sample or a t-digest and the public API stays the same.
    """

    latency_field: str = "duration_ms"
    status_field: str = "status"

    _latencies: list[float] = field(default_factory=list, init=False, repr=False)
    _status: Counter = field(default_factory=Counter, init=False, repr=False)
    total: int = field(default=0, init=False)

    def add(self, event: dict) -> None:
        self.total += 1
        status = event.get(self.status_field)
        if status is not None:
            self._status[str(status)] += 1
        value = event.get(self.latency_field)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            self._latencies.append(float(value))

    def merge(self, other: "Aggregator") -> "Aggregator":
        self.total += other.total
        self._latencies.extend(other._latencies)
        self._status.update(other._status)
        return self

    @property
    def error_rate(self) -> float:
        """Fraction of requests with a 4xx/5xx status code."""
        if not self._status:
            return 0.0
        errors = sum(c for s, c in self._status.items() if s[:1] in ("4", "5"))
        return errors / sum(self._status.values())

    def latency(self) -> LatencyStats:
        vals = sorted(self._latencies)
        n = len(vals)
        return LatencyStats(
            count=n,
            mean=(sum(vals) / n if n else 0.0),
            p50=_percentile(vals, 50),
            p95=_percentile(vals, 95),
            p99=_percentile(vals, 99),
            max=(vals[-1] if vals else 0.0),
        )

    def summary(self) -> dict:
        lat = self.latency()
        return {
            "events": self.total,
            "latency_samples": lat.count,
            "error_rate": round(self.error_rate, 4),
            "latency_ms": {
                "mean": round(lat.mean, 2),
                "p50": round(lat.p50, 2),
                "p95": round(lat.p95, 2),
                "p99": round(lat.p99, 2),
                "max": round(lat.max, 2),
            },
            "by_status": dict(self._status.most_common()),
        }


def process_files(
    paths: Sequence[str | Path],
    *,
    agg_factory: Callable[[], Aggregator] = Aggregator,
    workers: int = 4,
    strict: bool = False,
) -> Aggregator:
    """Aggregate one or more sources into a single Aggregator.

    Threads (not processes) because the bottleneck is reading/decompressing
    files. The JSON parsing holds the GIL, but it's cheap next to the I/O wait;
    if profiling ever says otherwise, move to ProcessPoolExecutor.
    """

    def worker(path: str | Path) -> Aggregator:
        agg = agg_factory()
        with open_source(path) as lines:
            for event in parse_events(lines, strict=strict):
                agg.add(event)
        return agg

    result = agg_factory()
    if len(paths) <= 1:
        # Don't pay for a thread pool to read a single file (or stdin).
        for path in paths:
            result.merge(worker(path))
        return result

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(worker, p): p for p in paths}
        for fut in as_completed(futures):
            path = futures[fut]
            try:
                result.merge(fut.result())
            except OSError as exc:
                log.error("could not read %s: %s", path, exc)
    return result


def iter_metrics(summary: dict, prefix: str = "") -> Iterator[tuple[str, object]]:
    """Flatten the nested summary into (metric, value) pairs for tabular output."""
    for key, value in summary.items():
        name = f"{prefix}{key}"
        if isinstance(value, dict):
            yield from iter_metrics(value, prefix=f"{name}.")
        else:
            yield name, value


def write_summary(summary: dict, fmt: str, out) -> None:
    if fmt == "json":
        json.dump(summary, out, indent=2)
        out.write("\n")
    elif fmt == "csv":
        # Force \n endings - csv defaults to \r\n, which doubles up to \r\r\n
        # when stdout already translates newlines on Windows.
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(("metric", "value"))
        writer.writerows(iter_metrics(summary))
    else:  # pragma: no cover - argparse restricts the choices
        raise ValueError(f"unknown output format: {fmt!r}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="eventstats",
        description="Summarize latency/error metrics from JSON-lines logs.",
    )
    parser.add_argument("paths", nargs="*", default=["-"],
                        help="input files (.jsonl / .gz) or '-' for stdin")
    parser.add_argument("--latency-field", default="duration_ms",
                        help="event key holding latency in ms (default: duration_ms)")
    parser.add_argument("--status-field", default="status",
                        help="event key holding the status code (default: status)")
    parser.add_argument("-f", "--format", choices=("json", "csv"), default="json",
                        help="output format (default: json)")
    parser.add_argument("-j", "--workers", type=int, default=4,
                        help="max concurrent files (default: 4)")
    parser.add_argument("--strict", action="store_true",
                        help="fail on malformed lines instead of skipping them")
    parser.add_argument("-v", "--verbose", action="store_true",
                        help="log skipped/retried events to stderr")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.WARNING,
        format="%(levelname)s %(message)s",
    )

    factory = lambda: Aggregator(args.latency_field, args.status_field)  # noqa: E731
    try:
        agg = process_files(args.paths, agg_factory=factory,
                            workers=args.workers, strict=args.strict)
    except (json.JSONDecodeError, ValueError) as exc:
        print(f"eventstats: {exc}", file=sys.stderr)
        return 1

    write_summary(agg.summary(), args.format, sys.stdout)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
