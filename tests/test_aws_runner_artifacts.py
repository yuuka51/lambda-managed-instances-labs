from __future__ import annotations

import threading
from pathlib import Path

import pytest

from lmi_lab.runners import aws_runner

TSV = "user_id\ttags\tlevels\ttimestamps\top_type\n1\ta\t1\t2024-01-01 00:00:00\tupsert\n"


class DummyResult:
    def __init__(self, diff_path: Path) -> None:
        self.diff_path = diff_path

    def to_dict(self) -> dict:
        return {"engine": "duckdb", "diff_path": str(self.diff_path)}


def _event(**overrides) -> dict:
    event = {
        "action": "compare",
        "bucket": "b",
        "before_key": "datasets/run/before.tsv",
        "after_key": "datasets/run/after.tsv",
        "out_prefix": "results/test",
        "engines": "duckdb",
    }
    event.update(overrides)
    return event


@pytest.fixture
def fakes(monkeypatch):
    state = {"uploaded": [], "downloaded": [], "workdirs": []}

    def fake_download_file(bucket: str, key: str, dest: Path) -> None:
        state["downloaded"].append((bucket, key))
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(TSV, encoding="utf-8")

    def fake_upload_file(bucket: str, key: str, src: Path) -> None:
        state["uploaded"].append((bucket, key, src.name))

    def fake_run_compare(cfg, _engine):
        state["workdirs"].append(cfg.outdir.parent)
        diff_path = cfg.outdir / "diff_duckdb.csv"
        diff_path.write_text("kind,user_id\n", encoding="utf-8")
        return DummyResult(diff_path)

    monkeypatch.setattr(aws_runner, "download_file", fake_download_file)
    monkeypatch.setattr(aws_runner, "upload_file", fake_upload_file)
    monkeypatch.setattr(aws_runner, "run_compare", fake_run_compare)
    return state


def test_uploads_only_current_compare_artifacts(fakes) -> None:
    response = aws_runner.run_event(_event())

    assert response["ok"] is True
    assert [name for _, _, name in fakes["uploaded"]] == ["summary.json", "diff_duckdb.csv"]
    assert all(key.startswith("results/test/") for _, key, _ in fakes["uploaded"])


def test_workdir_is_removed_after_success(fakes) -> None:
    aws_runner.run_event(_event())

    assert fakes["workdirs"] and not fakes["workdirs"][0].exists()


def test_workdir_is_removed_when_processing_fails(fakes, monkeypatch) -> None:
    def boom(cfg, _engine):
        fakes["workdirs"].append(cfg.outdir.parent)
        raise RuntimeError("boom")

    monkeypatch.setattr(aws_runner, "run_compare", boom)

    with pytest.raises(RuntimeError):
        aws_runner.run_event(_event())

    assert not fakes["workdirs"][0].exists()


def test_sequential_invocations_use_isolated_workdirs(fakes) -> None:
    aws_runner.run_event(_event())
    aws_runner.run_event(_event())

    first, second = fakes["workdirs"]
    assert first != second


def test_concurrent_invocations_do_not_share_workdirs(fakes) -> None:
    errors: list[Exception] = []

    def work() -> None:
        try:
            aws_runner.run_event(_event())
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=work) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors
    assert len(set(fakes["workdirs"])) == 4


def test_bucket_defaults_to_configured_bucket_when_omitted(fakes) -> None:
    event = _event()
    del event["bucket"]

    aws_runner.run_event(event)

    assert {b for b, _ in fakes["downloaded"]} == {"b"}


@pytest.mark.parametrize(
    "overrides",
    [
        {"bucket": "other-bucket"},
        {"before_key": "private/secret.tsv"},
        {"after_key": "datasets/../private/secret.tsv"},
        {"before_key": "/datasets/x.tsv"},
        {"before_key": "datasets//x.tsv"},
        {"before_key": ""},
        {"before_key": None},
        {"out_prefix": "datasets/overwrite/"},
        {"out_prefix": "results/../datasets/x"},
    ],
)
def test_rejects_inputs_outside_allowed_boundaries(fakes, overrides) -> None:
    with pytest.raises(aws_runner.InvalidEventError):
        aws_runner.run_event(_event(**overrides))

    assert fakes["downloaded"] == [] and fakes["uploaded"] == []


def test_rejects_when_no_bucket_is_configured(fakes, monkeypatch) -> None:
    monkeypatch.delenv("LMI_ALLOWED_BUCKETS")

    with pytest.raises(aws_runner.InvalidEventError):
        aws_runner.run_event(_event())


def test_custom_prefixes_from_environment(fakes, monkeypatch) -> None:
    monkeypatch.setenv("LMI_ALLOWED_INPUT_PREFIXES", "in/")
    monkeypatch.setenv("LMI_ALLOWED_OUTPUT_PREFIXES", "out/")

    aws_runner.run_event(_event(before_key="in/a.tsv", after_key="in/b.tsv", out_prefix="out/x"))

    with pytest.raises(aws_runner.InvalidEventError):
        aws_runner.run_event(_event())
