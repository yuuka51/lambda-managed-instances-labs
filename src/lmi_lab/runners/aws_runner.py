from __future__ import annotations

import os
from pathlib import Path
import posixpath
import tempfile

from lmi_lab.core.config import RunConfig
from lmi_lab.core.io_s3 import download_file, upload_file
from lmi_lab.core.result_writer import write_json
from lmi_lab.runners.benchmark import run_benchmark
from lmi_lab.runners.compare import resolve_engines, run_compare


DEFAULT_INPUT_PREFIXES = "datasets/"
DEFAULT_OUTPUT_PREFIXES = "results/"


class InvalidEventError(ValueError):
    """イベント入力が許可境界(バケット/プレフィックス)を外れている。"""


def _env_list(name: str, default: str) -> list[str]:
    return [v.strip() for v in os.environ.get(name, default).split(",") if v.strip()]


def _validate_key(field: str, key: object, allowed_prefixes: list[str]) -> str:
    if not isinstance(key, str) or not key:
        raise InvalidEventError(f"{field} must be a non-empty string")
    # "a/../b" のように正規化後に許可プレフィックス外へ出る入力を、文字列一致の前に弾く。
    if key.startswith("/") or "\\" in key or "\x00" in key or ".." in key.split("/"):
        raise InvalidEventError(f"{field} contains an unsafe path: {key!r}")
    if posixpath.normpath(key) != key.rstrip("/"):
        raise InvalidEventError(f"{field} is not a normalized path: {key!r}")
    if not any(key.startswith(p) for p in allowed_prefixes):
        raise InvalidEventError(f"{field} is outside the allowed prefixes: {key!r}")
    return key


def validate_event(event: dict) -> tuple[str, str, str, str]:
    # 許可バケットは環境変数でのみ決める。未設定ならイベントを信用せず拒否する(fail closed)。
    allowed_buckets = _env_list("LMI_ALLOWED_BUCKETS", os.environ.get("LMI_BUCKET", ""))
    if not allowed_buckets:
        raise InvalidEventError("LMI_ALLOWED_BUCKETS (or LMI_BUCKET) must be configured")
    bucket = event.get("bucket", allowed_buckets[0])
    if bucket not in allowed_buckets:
        raise InvalidEventError("bucket is not allowed")

    in_prefixes = _env_list("LMI_ALLOWED_INPUT_PREFIXES", DEFAULT_INPUT_PREFIXES)
    out_prefixes = _env_list("LMI_ALLOWED_OUTPUT_PREFIXES", DEFAULT_OUTPUT_PREFIXES)
    before_key = _validate_key("before_key", event.get("before_key"), in_prefixes)
    after_key = _validate_key("after_key", event.get("after_key"), in_prefixes)
    out_prefix = _validate_key(
        "out_prefix", event.get("out_prefix", "results/run000/lambda/tmp"), out_prefixes
    )
    return bucket, before_key, after_key, out_prefix


def run_event(event: dict) -> dict:
    bucket, before_key, after_key, out_prefix = validate_event(event)
    # /tmp は呼び出し間で再利用されるため、リクエストごとの作業ディレクトリを使い必ず削除する。
    with tempfile.TemporaryDirectory(prefix="lmi_lab_") as tmp:
        return _run_event(event, bucket, before_key, after_key, out_prefix, Path(tmp))


def _run_event(
    event: dict,
    bucket: str,
    before_key: str,
    after_key: str,
    out_prefix: str,
    workdir: Path,
) -> dict:
    action = event.get("action", "compare")
    before = workdir / "before.tsv"
    after = workdir / "after.tsv"
    outdir = workdir / "out"
    outdir.mkdir(parents=True, exist_ok=True)

    download_file(bucket, before_key, before)
    download_file(bucket, after_key, after)

    cfg = RunConfig(
        before=before,
        after=after,
        outdir=outdir,
        engines=resolve_engines(event.get("engines", "duckdb")),
        strictness=event.get("strictness", "A"),
        action=action,
        memray=bool(event.get("memray", False)),
    )

    def run_action() -> tuple[dict, list[Path]]:
        paths = [outdir / "summary.json"]
        if action == "benchmark":
            results = run_benchmark(cfg)
            payload = {"action": action, "results": results}
            paths.extend([outdir / "benchmark.json", outdir / "benchmark.md"])
            paths.extend(
                Path(row["diff_path"])
                for row in results
                if row.get("success") and row.get("diff_path")
            )
            return payload, paths

        result = run_compare(cfg, cfg.engines[0])
        payload = {"action": action, "result": result.to_dict()}
        paths.append(result.diff_path)
        return payload, paths

    if cfg.memray:
        memray_path = outdir / "memray.bin"
        try:
            import memray  # type: ignore[import-not-found]
        except Exception as exc:  # noqa: BLE001
            payload, artifact_paths = run_action()
            payload["memray_status"] = "failed"
            payload["memray_error"] = str(exc)
        else:
            with memray.Tracker(str(memray_path)):
                payload, artifact_paths = run_action()
            if memray_path.exists() and memray_path.stat().st_size > 0:
                payload["memray_status"] = "ok"
                artifact_paths.append(memray_path)
            else:
                payload["memray_status"] = "failed"
                payload["memray_error"] = "memray did not produce a non-empty output file"
    else:
        payload, artifact_paths = run_action()

    summary_path = outdir / "summary.json"
    write_json(summary_path, payload)

    uploads = [path for path in dict.fromkeys(artifact_paths) if path.exists()]

    uploaded = []
    for path in uploads:
        key = f"{out_prefix.rstrip('/')}/{path.name}"
        upload_file(bucket, key, path)
        uploaded.append(key)

    return {"ok": True, "uploaded": uploaded, "payload": payload}
