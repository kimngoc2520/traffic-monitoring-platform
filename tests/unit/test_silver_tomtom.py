import json

import pytest

from conftest import DAY, tomtom, write_bronze
from src.streaming.silver import run_silver


def read(spark, tmp, *parts):
    return spark.read.parquet(str(tmp / "out" / "silver" / Path_join(parts)))


def Path_join(parts):
    return "/".join(parts)


def reasons(spark, tmp, source="tomtom"):
    q = spark.read.parquet(str(tmp / "out" / "silver" / "_quarantine" / source / f"date={DAY}"))
    out = {}
    for r in q.collect():  # several quarantined rows can share an event_id: union their reasons
        out.setdefault(r.event_id, set()).update(r.quarantine_reason)
    return out


def test_tomtom_rules(spark, env):
    lines = [
        tomtom("ok"),
        tomtom("dup"), tomtom("dup"),                                   # identical duplicate
        tomtom("conf"),                                                  # conflict: same id ...
        tomtom("conf", flow={"currentSpeed": 99}),                       # ... different payload
        tomtom("conf_bad", flow={"currentSpeed": -5, "freeFlowSpeed": 40}),
        tomtom("conf_bad", flow={"currentSpeed": 10, "freeFlowSpeed": 40}),
        tomtom("nospeed", flow={"freeFlowSpeed": 40}),                   # missing current_speed
        tomtom("noconf", flow={"currentSpeed": 20, "freeFlowSpeed": 40}),  # conf NULL -> warning
        tomtom("ff0", flow={"currentSpeed": 20, "freeFlowSpeed": 0}),    # ratio NULL
        tomtom("badconf", flow={"currentSpeed": 20, "freeFlowSpeed": 40, "confidence": 1.5}),
        tomtom(None), "{bad", "not json",
    ]
    write_bronze(env, "tomtom", lines)
    log = run_silver(spark, "tomtom", DAY)
    assert log["input_records"] == len(lines)
    assert log["input_records"] == (log["silver_records"] + log["quarantined_records"]
                                    + log["duplicates_removed"])
    q = reasons(spark, env)
    assert q["nospeed"] == {"MISSING_CURRENT_SPEED"}
    assert q["badconf"] == {"CONFIDENCE_OUT_OF_RANGE"}
    assert "EVENT_ID_CONTENT_CONFLICT" in q["conf"]
    # conflict must NOT erase the row's other errors
    assert {"NEGATIVE_CURRENT_SPEED", "EVENT_ID_CONTENT_CONFLICT"} <= q["conf_bad"]
    silver = {r.event_id: r for r in spark.read.parquet(
        str(env / "out" / "silver" / "tomtom" / f"date={DAY}")).collect()}
    assert set(silver) == {"ok", "dup", "noconf", "ff0"}
    assert silver["ff0"].speed_ratio is None and silver["ok"].speed_ratio == 0.5
    assert silver["noconf"].confidence is None


def test_outputs_contract(spark, env):
    write_bronze(env, "tomtom", [tomtom("a"), tomtom("b", flow={"currentSpeed": 20})])
    log = run_silver(spark, "tomtom", DAY)
    out = env / "out" / "silver"
    marker = json.loads((out / "tomtom" / f"date={DAY}" / "_SUCCESS.json").read_text())
    assert marker["status"] == "success" and marker["silver_records"] == 2
    assert marker["processing_run_id"] == log["processing_run_id"]
    rep = json.loads((out / "_metadata" / "quality_reports" / "tomtom" / f"date={DAY}"
                      / "quality_report.json").read_text())
    for k in ("completeness", "validity_errors_by_reason", "uniqueness", "warnings",
              "plausibility_ranges"):
        assert k in rep
    assert rep["warnings"]["missing_free_flow_speed"] == 1
    assert rep["uniqueness"]["duplicate_event_ids_in_silver"] == 0
    logd = out / "_metadata" / "processing_logs" / "tomtom" / f"date={DAY}"
    entry = json.loads((logd / "run_001.json").read_text())
    assert entry["input_sha256"] and entry["spark_application_id"] and entry["input_uri"]
    assert [s["step"] for s in entry["steps"]][-1] == "publish"
    assert (out / "_metadata" / "schema" / "tomtom_schema.json").exists()
    assert (out / "_metadata" / "checkpoints" / "tomtom" / f"date={DAY}.json").exists()
    # no staging leftovers
    assert not list((out / "_staging").rglob("*.parquet")) if (out / "_staging").exists() else True


def test_skip_and_force(spark, env):
    write_bronze(env, "tomtom", [tomtom("a")])
    run_silver(spark, "tomtom", DAY)
    assert run_silver(spark, "tomtom", DAY)["status"] == "skipped_unchanged"
    assert run_silver(spark, "tomtom", DAY, force=True)["status"] == "success"
    logd = env / "out" / "silver" / "_metadata" / "processing_logs" / "tomtom" / f"date={DAY}"
    assert sorted(p.name for p in logd.iterdir() if p.suffix == ".json")[-1] == "run_003.json"


def test_changed_bronze_is_reprocessed(spark, env):
    write_bronze(env, "tomtom", [tomtom("a")])
    run_silver(spark, "tomtom", DAY)
    write_bronze(env, "tomtom", [tomtom("a"), tomtom("b")])
    assert run_silver(spark, "tomtom", DAY)["silver_records"] == 2


def test_failed_publish_keeps_previous_partition(spark, env, monkeypatch):
    from src.streaming.common.sink import Sink
    write_bronze(env, "tomtom", [tomtom("a")])
    first = run_silver(spark, "tomtom", DAY)
    part = env / "out" / "silver" / "tomtom" / f"date={DAY}"
    write_bronze(env, "tomtom", [tomtom("a"), tomtom("b"), tomtom("c")])

    real = Sink.write_json

    def flaky(self, rel, obj):  # fail only when the NEW marker is written
        if rel.endswith(f"tomtom/date={DAY}/_SUCCESS.json") and obj.get("processing_run_id") != first["processing_run_id"]:
            raise OSError("simulated crash while publishing")
        return real(self, rel, obj)

    monkeypatch.setattr(Sink, "write_json", flaky)
    with pytest.raises(OSError):
        run_silver(spark, "tomtom", DAY)
    monkeypatch.setattr(Sink, "write_json", real)

    marker = json.loads((part / "_SUCCESS.json").read_text())
    assert marker["processing_run_id"] == first["processing_run_id"]
    assert spark.read.parquet(str(part)).count() == 1          # old data intact


def test_no_valid_rows_keeps_previous_partition(spark, env):
    write_bronze(env, "tomtom", [tomtom("a")])
    first = run_silver(spark, "tomtom", DAY)
    write_bronze(env, "tomtom", ["{bad", "not json"])
    with pytest.raises(RuntimeError):
        run_silver(spark, "tomtom", DAY)
    part = env / "out" / "silver" / "tomtom" / f"date={DAY}"
    assert json.loads((part / "_SUCCESS.json").read_text())["processing_run_id"] == first["processing_run_id"]
    logd = env / "out" / "silver" / "_metadata" / "processing_logs" / "tomtom" / f"date={DAY}"
    assert json.loads((logd / "run_002.json").read_text())["status"] == "failed"


def test_bronze_without_marker_fails(spark, env):
    write_bronze(env, "tomtom", [tomtom("a")])
    (env / "in" / "bronze" / "tomtom" / f"date={DAY}" / "_SUCCESS.json").unlink()
    from src.streaming.common.bronze_reader import BronzeNotReady
    with pytest.raises(BronzeNotReady):
        run_silver(spark, "tomtom", DAY)


def test_publish_failing_before_old_partition_moves_keeps_old_data(spark, tmp_path):
    import os
    from src.streaming.common.sink import Sink
    sink = Sink(spark, str(tmp_path))
    for rel, txt in [("final/old.txt", "OLD"), ("stage/new.txt", "NEW")]:
        (tmp_path / rel.split("/")[0]).mkdir(exist_ok=True)
        (tmp_path / rel).write_text(txt)
    sink.write_json("final/_SUCCESS.json", {"run": "old"})
    real = sink.rename
    calls = []

    def flaky(src, dst):
        calls.append(src)
        if len(calls) == 1:
            raise OSError("first rename fails before anything moved")
        return real(src, dst)

    sink.rename = flaky
    try:
        sink.publish("stage", "final", "bk/final", "final/_SUCCESS.json", {"run": "new"})
        assert False, "publish should have raised"
    except OSError:
        pass
    assert os.path.exists(tmp_path / "final" / "old.txt")
    assert sink.read_json("final/_SUCCESS.json") == {"run": "old"}


def test_failed_run_does_not_overwrite_last_good_quarantine_and_report(spark, env):
    write_bronze(env, "tomtom", [tomtom("a"), tomtom(None)])
    first = run_silver(spark, "tomtom", DAY)
    out = env / "out" / "silver"
    report = out / "_metadata" / "quality_reports" / "tomtom" / f"date={DAY}" / "quality_report.json"
    before = report.read_text()
    assert json.loads(before)["processing_run_id"] == first["processing_run_id"]
    write_bronze(env, "tomtom", ["{bad", "not json"])  # second run: nothing valid, fails
    with pytest.raises(RuntimeError):
        run_silver(spark, "tomtom", DAY)
    assert report.read_text() == before                              # last good report intact
    assert spark.read.parquet(str(out / "_quarantine" / "tomtom" / f"date={DAY}")).count() == 1
    failed = list(report.parent.glob("failed_run_*.json"))
    assert len(failed) == 1 and json.loads(failed[0].read_text())["status"] == "failed"
    assert spark.read.parquet(str(out / "_quarantine_failed")).count() == 2  # evidence kept


def test_size_mismatch_is_not_treated_as_complete(spark, env, monkeypatch):
    from src.streaming.common import bronze_reader
    write_bronze(env, "tomtom", [tomtom("a")])
    real = bronze_reader.open_bronze

    def short(*a, **k):
        obj = real(*a, **k)
        obj.size += 5  # pretend R2 says the object is bigger than what was streamed
        return obj

    monkeypatch.setattr("src.streaming.silver.open_bronze", short)
    with pytest.raises(RuntimeError, match="incomplete"):
        run_silver(spark, "tomtom", DAY)
    assert not (env / "out" / "silver" / "tomtom" / f"date={DAY}" / "_SUCCESS.json").exists()
