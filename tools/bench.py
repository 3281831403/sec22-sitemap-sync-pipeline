"""Print every goal of sec22-sitemap-sync-pipeline next to its ceiling.

Usage:
    python tools/bench.py
    python tools/bench.py --scale small
    python tools/bench.py --scale large
    python tools/bench.py --scale tenfold
"""

import argparse
import random
import sys
import tracemalloc
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from corpus import (  # noqa: E402
    E1,
    GRADE,
    KEY,
    answer_map,
    bucket_answers,
    make_lines,
    make_specs,
    malformed_lines,
    malformed_specs,
    parse_reference,
    quality,
)

import sitemapsync as package  # noqa: E402
from sitemapsync import cache as cache_module  # noqa: E402
from sitemapsync import index as index_module  # noqa: E402
from sitemapsync import pipeline, report  # noqa: E402

ACC_MIN = 0.95
CACHE_CAPACITY = 48
TOTAL_KEYS = 19
SUMMARY_FIELDS = 23

PROFILES = {
    "small": {"rows": 600, "specs": 300, "query_ops": 335,
              "index_reads": 9, "ingest_ops": 4452,
              "index_ops": 1908, "bytes": 28360,
              "bytes_second": 28731},
    "large": {"rows": 1200, "specs": 600, "query_ops": 653,
              "index_reads": 9, "ingest_ops": 8904,
              "index_ops": 3816, "bytes": 28704,
              "bytes_second": 28708},
    "tenfold": {"rows": 12000, "specs": 6000, "query_ops": 6377,
                "index_reads": 9, "ingest_ops": 89040,
                "index_ops": 38160, "bytes": 28827,
                "bytes_second": 28827, "peak_kib": 10443},
}
DEFAULT_SCALES = ("small", "large")


def safe(call, default=None):
    try:
        return call()
    except Exception as error:  # noqa: BLE001 - the bench reports, it does not judge
        return "error:%s" % type(error).__name__


def consistency_gaps(pipe):
    gaps = 0
    for family, value, cell in pipe.cache.entries():
        if pipe.index.examine(family, value) != cell:
            gaps += 1
    return gaps


def run(scale):
    profile = PROFILES[scale]
    lines = make_lines(6101, profile["rows"])
    specs = make_specs(6102, profile["specs"])
    truth = bucket_answers(lines, specs)

    tracemalloc.start()
    try:
        out = safe(lambda: pipeline.run(lines, specs, truth), {}) or {}
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    _correct, accuracy = quality(out.get("answers", []), truth)
    summary = out.get("report", {})

    pipe = pipeline.Pipeline()
    safe(lambda: pipe.ingest(lines))
    safe(lambda: pipe.query(specs))
    cached = safe(lambda: pipe.cache.entries(), []) or []
    gaps = safe(lambda: consistency_gaps(pipe), "error")

    bad = malformed_lines(60)
    entries_before = pipe.index.entries()
    refused = safe(lambda: pipe.ingest(bad).get("rejected"), "error")
    growth = pipe.index.entries() - entries_before

    bad_requests = malformed_specs(30)
    answers_before = safe(lambda: len(pipe.query(specs)), "error")
    answers_after = safe(lambda: len(pipe.query(specs[:40] + bad_requests + specs[40:])), "error")
    refused_requests = ("error" if not isinstance(answers_after, int)
                        else len(specs) + len(bad_requests) - answers_after)

    warm = pipeline.Pipeline()
    safe(lambda: warm.ingest(lines))
    safe(lambda: warm.query(specs))
    first_pass = warm.metrics().get("query_ops", 0)
    safe(lambda: warm.query(specs))
    second_pass = warm.metrics().get("query_ops", 0) - first_pass

    shuffled = list(lines)
    random.Random(4242).shuffle(shuffled)
    mixed = safe(lambda: pipeline.run(shuffled, specs, truth), {}) or {}
    stable = bool(mixed) and out.get("snapshot") == mixed.get("snapshot")

    second_rows = make_lines(6210, profile["rows"] // 2)
    growth_pipe = pipeline.Pipeline()
    safe(lambda: growth_pipe.ingest(lines))
    safe(lambda: growth_pipe.query(specs))
    safe(lambda: growth_pipe.ingest(second_rows))
    safe(lambda: growth_pipe.query(specs))
    second_bytes = safe(lambda: len(growth_pipe.snapshot()), "error")

    missing = max(0, SUMMARY_FIELDS - len(summary))
    live = safe(lambda: pipe.metrics(), {}) or {}
    snapshot = safe(lambda: pipe.snapshot(), b"") or b""

    def current(field):
        value = summary.get(field)
        if value is None:
            value = live.get(field)
        if value is None and field == "bytes":
            value = len(snapshot)
        if value is None:
            value = 0
        return value

    print("scale=%s rows=%d requests=%d" % (scale, profile["rows"], profile["specs"]))
    print("  accuracy          current %.4f   floor %.2f   ok=%s"
          % (accuracy, ACC_MIN, accuracy >= ACC_MIN))
    print("  query_ops         current %-8s ceil %-6d ok=%s"
          % (current("query_ops"), profile["query_ops"],
             (current("query_ops") or 10 ** 9) <= profile["query_ops"]))
    print("  index_reads       current %-8s ceil %-6d ok=%s"
          % (current("index_reads"), profile["index_reads"],
             (current("index_reads") or 10 ** 9) <= profile["index_reads"]))
    print("  snapshot_bytes    current %-8s ceil %-6d ok=%s"
          % (current("bytes"), profile["bytes"],
             (current("bytes") or 10 ** 9) <= profile["bytes"]))
    print("  snapshot_bytes#2  current %-8s ceil %-6d ok=%s"
          % (second_bytes, profile["bytes_second"],
             isinstance(second_bytes, int) and second_bytes <= profile["bytes_second"]))
    print("  ingest_ops        current %-8s ceil %-6d ok=%s"
          % (current("ingest_ops"), profile["ingest_ops"],
             (current("ingest_ops") or 10 ** 9) <= profile["ingest_ops"]))
    print("  index_ops         current %-8s ceil %-6d ok=%s"
          % (current("index_ops"), profile["index_ops"],
             (current("index_ops") or 10 ** 9) <= profile["index_ops"]))
    if "peak_kib" in profile:
        peak_kib = peak / 1024.0
        print("  peak_memory       current %-8.0f KiB ceil %-6d ok=%s"
              % (peak_kib, profile["peak_kib"], peak_kib <= profile["peak_kib"]))
    print("  cache_gaps        current %-8s ceil 0      ok=%s"
          % (gaps, gaps == 0 and bool(cached)))
    print("  cached_entries    current %-8d ceil %-6d ok=%s"
          % (len(cached), CACHE_CAPACITY, 0 < len(cached) <= CACHE_CAPACITY))
    print("  index_cells       current %-8s need %-6d ok=%s"
          % (pipe.index.entries(), TOTAL_KEYS, pipe.index.entries() == TOTAL_KEYS))
    print("  refused_lines     current %-8s need %-6d ok=%s"
          % (refused, len(bad), refused == len(bad)))
    print("  refused_requests  current %-8s need %-6d ok=%s"
          % (refused_requests, len(bad_requests), refused_requests == len(bad_requests)))
    print("  entries_growth    current %-8d need 0      ok=%s" % (growth, growth == 0))
    print("  second_pass_ops   current %-8s below %-6s ok=%s"
          % (second_pass, first_pass, second_pass < first_pass))
    print("  order_stable      current %-8s need yes    ok=%s" % (stable, stable))
    print("  summary_fields    current %-8d need %-6d ok=%s"
          % (len(summary), SUMMARY_FIELDS, not missing))
    print()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", choices=sorted(PROFILES), default=None)
    args = parser.parse_args()
    for scale in ([args.scale] if args.scale else DEFAULT_SCALES):
        run(scale)
        print()


if __name__ == "__main__":
    main()
