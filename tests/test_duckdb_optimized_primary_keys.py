from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")

from lmi_lab.core.config import RunConfig  # noqa: E402
from lmi_lab.impls.engines.duckdb_engine_optimized import run_compare  # noqa: E402


def _config(tmp_path: Path, primary_keys: list[str]) -> RunConfig:
    before = tmp_path / "before.tsv"
    after = tmp_path / "after.tsv"
    before.write_text("user_id\tname\n1\ta\n2\tb\n", encoding="utf-8")
    after.write_text("user_id\tname\n1\ta\n2\tc\n3\td\n", encoding="utf-8")
    return RunConfig(before=before, after=after, outdir=tmp_path / "out", primary_keys=primary_keys)


def test_valid_primary_key_runs_and_detects_insert(tmp_path: Path) -> None:
    result = run_compare(_config(tmp_path, ["user_id"]))

    assert result.rows_diff >= 1


@pytest.mark.parametrize(
    "key", ["user_id; SELECT 1", "user_id) OR (1=1", 'a"b', "1abc", "", "user id"]
)
def test_rejects_unsafe_primary_key_identifier(tmp_path: Path, key: str) -> None:
    with pytest.raises(ValueError, match="unsafe primary key"):
        run_compare(_config(tmp_path, [key]))


def test_rejects_primary_key_missing_from_input_columns(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="not found"):
        run_compare(_config(tmp_path, ["no_such_col"]))


def test_rejects_empty_primary_keys(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="must not be empty"):
        run_compare(_config(tmp_path, []))
