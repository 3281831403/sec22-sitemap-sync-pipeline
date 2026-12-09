"""Public checks for sec22-sitemap-sync-pipeline.

The batch is generated deterministically, so a failure is reproducible.  These
checks pin the contract the counted targets are built on: what a batch reports
about itself, the shape of one answer, that the front store agrees with the
index, and that a malformed line never reaches the model.
"""

from __future__ import annotations

from corpus import (
    E1,
    GRADE,
    KEY,
    answer_map,
    bucket_answers,
    make_lines,
    make_specs,
    malformed_lines,
)

from sitemapsync import pipeline, report

ACC_MIN = 0.95
CACHE_CAPACITY = 48
QUERY_OPS_MAX = 335
INDEX_READS_MAX = 9
SNAPSHOT_MAX = 28360


def test_answer_and_summary_shape():
    lines = make_lines(5101, 400)
    specs = make_specs(5102, 200)
    truth = bucket_answers(lines, specs)
    out = pipeline.run(lines, specs, truth)
    answers = out["answers"]
    assert len(answers) == len(specs)
    for answer in answers:
        assert set(answer) == {"qid", "count", "hits"}
        assert isinstance(answer["qid"], str)
        assert isinstance(answer["count"], int) and not isinstance(answer["count"], bool)
        assert isinstance(answer["hits"], list) and len(answer["hits"]) <= 5
        for hit in answer["hits"]:
            assert set(hit) == {"id", "ts", KEY, GRADE, E1}
            assert isinstance(hit["id"], str)
            assert isinstance(hit["ts"], int)
    summary = out["report"]
    for field in report.FIELDS:
        assert field in summary, "summary is missing %s" % field
    assert summary["answered"] == len(specs)
    assert summary["bytes"] == len(out["snapshot"])
    assert 0.0 <= summary["accuracy"] <= 1.0
    assert out["bytes"] == len(out["snapshot"])


def test_accuracy_and_query_work():
    lines = make_lines(5103, 400)
    specs = make_specs(5104, 200)
    truth = bucket_answers(lines, specs)
    out = pipeline.run(lines, specs, truth)
    _correct, accuracy = quality_here(out["answers"], truth)
    assert accuracy >= ACC_MIN, "accuracy %.4f below %.2f" % (accuracy, ACC_MIN)
    summary = out["report"]
    assert summary["query_ops"] <= QUERY_OPS_MAX, "query work %s above %d" % (
        summary["query_ops"], QUERY_OPS_MAX)
    assert summary["index_reads"] <= INDEX_READS_MAX, "index reads %s above %d" % (
        summary["index_reads"], INDEX_READS_MAX)


def quality_here(answers, truth):
    correct = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer["qid"])
        if wanted is None:
            continue
        seen += 1
        if (int(answer["count"]) == int(wanted[0])
                and [hit["id"] for hit in answer["hits"]] == list(wanted[1])):
            correct += 1
    return correct, (float(correct) / seen if seen else 0.0)


def test_cache_bounded_and_consistent():
    lines = make_lines(5105, 400)
    specs = make_specs(5106, 200, focus=4)
    truth = bucket_answers(lines, specs)
    pipe = pipeline.Pipeline()
    pipe.ingest(lines)
    answers = pipe.query(specs)
    _correct, accuracy = quality_here(answers, truth)
    assert accuracy >= ACC_MIN, "accuracy %.4f below %.2f" % (accuracy, ACC_MIN)
    cached = pipe.cache.entries()
    assert cached, "the request pass cached nothing"
    assert len(cached) <= CACHE_CAPACITY, "cache holds %d entries above %d" % (
        len(cached), CACHE_CAPACITY)
    for family, value, cell in cached:
        stat = pipe.index.examine(family, value)
        assert stat == cell, "cached counters for %s=%s disagree with the index" % (family, value)


def test_malformed_lines_leave_no_state():
    pipe = pipeline.Pipeline()
    bad = malformed_lines(60)
    result = pipe.ingest(bad)
    assert result["rejected"] == len(bad), "every malformed line must be refused"
    assert result["accepted"] == 0
    assert pipe.index.entries() == 0, "refused lines entered the model"
    assert pipe.metrics()["rejected"] == len(bad)
    good = make_lines(5107, 80)
    assert pipe.ingest(good)["accepted"] == len(good)
    assert pipe.index.entries() > 0


def test_order_stability_and_snapshot_size():
    lines = make_lines(5108, 300)
    specs = make_specs(5109, 100)
    truth = bucket_answers(lines, specs)
    first = pipeline.run(lines, specs, truth)
    second = pipeline.run(list(reversed(lines)), specs, truth)
    assert first["snapshot"] == second["snapshot"], "the stored model depends on line order"
    assert answer_map(first["answers"]) == answer_map(second["answers"])
    assert first["report"]["bytes"] <= SNAPSHOT_MAX, "model snapshot %d bytes above %d" % (
        first["report"]["bytes"], SNAPSHOT_MAX)
