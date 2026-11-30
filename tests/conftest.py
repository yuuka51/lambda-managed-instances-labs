import pytest


@pytest.fixture(autouse=True)
def _allowed_bucket(monkeypatch):
    monkeypatch.setenv("LMI_ALLOWED_BUCKETS", "b")
    monkeypatch.delenv("LMI_BUCKET", raising=False)
    monkeypatch.delenv("LMI_ALLOWED_INPUT_PREFIXES", raising=False)
    monkeypatch.delenv("LMI_ALLOWED_OUTPUT_PREFIXES", raising=False)
