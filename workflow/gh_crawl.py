#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GitHub Actions runner wrapper cho `script/crawler.py`.

Chức năng:
  1. Nếu có secret `RG_COOKIES_JSON` (trên repo public, không commit file cookie thật),
     tự tạo tạm `script/rg_cookie.py` trong runner để dùng tier ResearchGate.
  2. Nếu `BATCH_SOURCE=minio`, tự tải `resolve/<batch>.json` (và `crawler/<batch>.json` nếu có để resume) từ MinIO.
  3. Gọi `script/crawler.py --input resolve/<batch>.json` với các cờ tương ứng.
  4. Nếu `UPLOAD_MINIO=true`, đẩy các PDF thành công trong `pdf/<batch>/` lên MinIO,
     gắn `minio_url` vào `crawler/<batch>.json`, đồng thời upload `crawler/<batch>.json` lên MinIO.
  5. Ghi bảng thống kê tóm tắt vào `GITHUB_STEP_SUMMARY`.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import subprocess
import sys


WORKFLOW_DIR = Path(__file__).resolve().parent
ROOT_DIR = WORKFLOW_DIR.parent
SCRIPT_DIR = ROOT_DIR / "script"
RESOLVE_DIR = ROOT_DIR / "resolve"
CRAWLER_DIR = ROOT_DIR / "crawler"
PDF_DIR = ROOT_DIR / "pdf"


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _sanitize_name(value: str) -> str:
    return re.sub(r'[<>:"/\\|?*#%\s]', "_", value or "").strip(" ._") or "unknown"


def _make_minio_key(record: dict, pdf_path: Path) -> str:
    base = pdf_path.stem
    rid = str(record.get("id") or "").strip()
    doi = str(record.get("doi") or "").strip()
    if rid and base == rid and doi:
        return f"{_sanitize_name(doi)}__{rid[:8]}.pdf"
    return f"{_sanitize_name(base)}.pdf"


def _get_s3():
    import boto3

    ep = (os.environ.get("MINIO_ENDPOINT") or "").strip()
    ak = (os.environ.get("MINIO_ACCESS_KEY") or "").strip()
    sk = (os.environ.get("MINIO_SECRET_KEY") or "").strip()
    if not ep or not ak or not sk:
        raise RuntimeError("Thiếu MINIO_ENDPOINT / MINIO_ACCESS_KEY / MINIO_SECRET_KEY trong GitHub Secrets.")
    client = boto3.client(
        "s3",
        endpoint_url=ep,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
    )
    try:
        handlers = list(client.meta.events._emitter._handlers.prefix_search("needs-retry.s3"))
        for h in handlers:
            if "S3RegionRedirector" in type(getattr(h, "__self__", None)).__name__:
                client.meta.events.unregister("needs-retry.s3", handler=h)
    except Exception:
        pass
    return client


def _inject_rg_cookies_if_provided() -> None:
    raw_cookies = (os.environ.get("RG_COOKIES_JSON") or "").strip()
    if not raw_cookies:
        return
    try:
        parsed = json.loads(raw_cookies)
    except json.JSONDecodeError as exc:
        print(f"[WARN] RG_COOKIES_JSON không phải JSON hợp lệ: {exc}", flush=True)
        return
    target = SCRIPT_DIR / "rg_cookie.py"
    target.write_text(f"COOKIES = {json.dumps(parsed, ensure_ascii=False)}\n", encoding="utf-8")
    print(f"[GH Runner] Injected runtime cookies into {target}", flush=True)


def _download_job_batch_from_minio(job_id: str, batch_name: str) -> str:
    """Tải file JSON động đã lọc sẵn (_gh_jobs/<job_id>/<batch>.json) từ MinIO về resolve/<batch>.json."""
    s3 = _get_s3()
    bucket = (os.environ.get("MINIO_BUCKET") or "").strip()
    if not bucket:
        raise RuntimeError("Thiếu MINIO_BUCKET trong GitHub Secrets.")

    RESOLVE_DIR.mkdir(parents=True, exist_ok=True)
    CRAWLER_DIR.mkdir(parents=True, exist_ok=True)

    job_key = f"_gh_jobs/{job_id}/{batch_name}.json"
    resolve_local = RESOLVE_DIR / f"{batch_name}.json"
    print(f"[GH Runner] Downloading on-demand job JSON: s3://{bucket}/{job_key} -> {resolve_local}", flush=True)
    body = s3.get_object(Bucket=bucket, Key=job_key)["Body"].read()
    resolve_local.write_bytes(body)
    try:
        items = json.loads(body.decode("utf-8-sig"))
        print(f"[GH Runner] Loaded {len(items)} pending/failed items for batch '{batch_name}'", flush=True)
    except Exception:
        pass
    return job_key


def _cleanup_job_key_from_minio(job_key: str) -> None:
    """Xoá file JSON tạm `_gh_jobs/...` khỏi MinIO sau khi runner đã nhận xong để bucket sạch 100% PDF."""
    if not job_key:
        return
    try:
        s3 = _get_s3()
        bucket = (os.environ.get("MINIO_BUCKET") or "").strip()
        if bucket:
            s3.delete_object(Bucket=bucket, Key=job_key)
            print(f"[GH Runner] Cleaned up temp job file: s3://{bucket}/{job_key}", flush=True)
    except Exception as exc:
        print(f"[GH Runner WARN] Could not delete temp job file {job_key}: {exc}", flush=True)


def _upload_results_to_minio(batch_name: str) -> tuple[int, int]:
    s3 = _get_s3()
    endpoint = (os.environ.get("MINIO_ENDPOINT") or "").strip().rstrip("/")
    bucket = (os.environ.get("MINIO_BUCKET") or "").strip()
    if not bucket:
        raise RuntimeError("Thiếu MINIO_BUCKET trong GitHub Secrets.")

    crawler_json = CRAWLER_DIR / f"{batch_name}.json"
    if not crawler_json.is_file():
        return 0, 0

    rows = json.loads(crawler_json.read_text(encoding="utf-8-sig"))
    uploaded = 0
    errors = 0

    for row in rows:
        if not isinstance(row, dict):
            continue
        if str(row.get("status") or "").lower() != "success":
            row.setdefault("minio_status", "skipped")
            row.setdefault("minio_url", "")
            row.setdefault("db_status", "skipped")
            continue
        if str(row.get("minio_status") or "").lower() == "success" and str(row.get("minio_url") or "").strip():
            row.setdefault("db_status", "pending")
            uploaded += 1
            continue
        rel_pdf = str(row.get("pdf_path") or "").strip()
        if not rel_pdf:
            row["minio_status"] = "failed"
            row["minio_error"] = "Missing pdf_path"
            continue
        pdf_file = Path(rel_pdf) if Path(rel_pdf).is_absolute() else (ROOT_DIR / rel_pdf)
        if not pdf_file.is_file() or pdf_file.stat().st_size <= 0:
            row["minio_status"] = "failed"
            row["minio_error"] = f"Missing PDF on runner: {rel_pdf}"
            continue

        key = _make_minio_key(row, pdf_file)
        try:
            exists = False
            try:
                s3.head_object(Bucket=bucket, Key=key)
                exists = True
            except Exception:
                exists = False
            if not exists:
                with open(pdf_file, "rb") as fh:
                    s3.put_object(Bucket=bucket, Key=key, Body=fh, ContentType="application/pdf")
            row["minio_url"] = f"{endpoint}/{bucket}/{key}"
            row["minio_status"] = "success"
            row["minio_error"] = ""
            row.setdefault("db_status", "pending")
            row.setdefault("db_error", "")
            row["status_call_api"] = "minio_only"
            uploaded += 1
        except Exception as exc:
            print(f"[MINIO WARN] Failed uploading {pdf_file.name}: {exc}", flush=True)
            row["minio_status"] = "failed"
            row["minio_error"] = str(exc)[:200]
            row.setdefault("db_status", "skipped")
            errors += 1

    crawler_json.write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")

    # Lưu bản upload/<batch>.json giống local
    upload_dir = ROOT_DIR / "upload"
    upload_dir.mkdir(parents=True, exist_ok=True)
    upload_json = upload_dir / f"{batch_name}.json"
    upload_json.write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"[MINIO] Uploaded {uploaded} PDFs to bucket '{bucket}' (no prefix, errors={errors})", flush=True)
    return uploaded, errors


def _write_step_summary(batch_name: str, uploaded_minio: int | None = None) -> None:
    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    crawler_json = CRAWLER_DIR / f"{batch_name}.json"
    total = ok = fail = 0
    if crawler_json.is_file():
        rows = json.loads(crawler_json.read_text(encoding="utf-8-sig"))
        if isinstance(rows, list):
            total = len(rows)
            ok = sum(1 for r in rows if isinstance(r, dict) and str(r.get("status") or "").lower() == "success")
            fail = sum(1 for r in rows if isinstance(r, dict) and str(r.get("status") or "").lower() == "failed")

    lines = [
        f"### Crawl Batch `{batch_name}`",
        "",
        f"- **Total processed:** {total}",
        f"- **Success:** {ok}",
        f"- **Failed:** {fail}",
    ]
    if uploaded_minio is not None:
        lines.append(f"- **MinIO PDFs uploaded:** {uploaded_minio}")

    text = "\n".join(lines) + "\n"
    print("\n" + text, flush=True)
    if summary_file:
        with open(summary_file, "a", encoding="utf-8") as fh:
            fh.write(text)


def main() -> int:
    batch_name = (os.environ.get("BATCH_NAME") or "").strip().removesuffix(".json")
    job_id = (os.environ.get("JOB_ID") or "").strip()
    if not batch_name:
        print("[ERROR] Thiếu biến môi trường BATCH_NAME.", file=sys.stderr)
        return 2

    _inject_rg_cookies_if_provided()

    job_key = ""
    if job_id:
        job_key = _download_job_batch_from_minio(job_id, batch_name)

    input_json = RESOLVE_DIR / f"{batch_name}.json"
    if not input_json.is_file():
        print(f"[ERROR] Không tìm thấy file batch: {input_json}", file=sys.stderr)
        return 2

    cmd = [sys.executable, str(SCRIPT_DIR / "crawler.py"), "--input", str(input_json)]

    browser = (os.environ.get("CRAWL_BROWSER") or "cloakbrowser").strip().lower()
    if browser == "camoufox":
        cmd.append("--camoufox")
    if not _env_bool("ENABLE_PMC", True):
        cmd.append("--no-pmc")
    if _env_bool("FORCE_RG", False):
        cmd.append("--rg")
    elif not _env_bool("ENABLE_RG", True):
        cmd.append("--no-rg")
    if _env_bool("ENABLE_SCHOLAR", False):
        cmd.append("--scholar")

    curl_workers = (os.environ.get("CURL_WORKERS") or "8").strip()
    browser_recycle = (os.environ.get("BROWSER_RECYCLE") or "50").strip()
    rg_max_blocks = (os.environ.get("RG_MAX_BLOCKS") or "5").strip()
    max_minutes = (os.environ.get("MAX_MINUTES") or "320").strip()
    cmd.extend([
        "--curl-workers", curl_workers,
        "--browser-recycle", browser_recycle,
        "--rg-max-blocks", rg_max_blocks,
        "--max-minutes", max_minutes,
    ])
    if _env_bool("UPLOAD_MINIO", True):
        cmd.extend(["--upload-minio-live", "--delete-local-after-minio"])
        gh_run_id = (os.environ.get("GITHUB_RUN_ID") or "").strip()
        if gh_run_id:
            cmd.extend([
                "--progress-minio-key", f"_gh_progress/{gh_run_id}/{batch_name}.json",
                "--live-json-minio-key", f"_gh_live/{gh_run_id}/{batch_name}.json",
            ])

    try:
        print(f"[GH Runner] Executing: {' '.join(cmd)}", flush=True)
        proc = subprocess.run(cmd, cwd=str(ROOT_DIR))
        print(f"[GH Runner] crawler.py exited with code {proc.returncode}", flush=True)

        uploaded_minio: int | None = None
        if _env_bool("UPLOAD_MINIO", True):
            uploaded_minio, _ = _upload_results_to_minio(batch_name)
            # Cap nhat ban snapshot cuoi cung len _gh_live/<run_id>/<batch>.json
            gh_run_id = (os.environ.get("GITHUB_RUN_ID") or "").strip()
            upload_json_final = ROOT_DIR / "upload" / f"{batch_name}.json"
            if gh_run_id and upload_json_final.is_file():
                try:
                    s3 = _get_s3()
                    bucket = (os.environ.get("MINIO_BUCKET") or "").strip()
                    if bucket:
                        s3.put_object(
                            Bucket=bucket,
                            Key=f"_gh_live/{gh_run_id}/{batch_name}.json",
                            Body=upload_json_final.read_bytes(),
                            ContentType="application/json",
                        )
                except Exception:
                    pass

        _write_step_summary(batch_name, uploaded_minio=uploaded_minio)

        # Trả về 0 miễn là đã tạo ra file crawler/<batch>.json (kể cả khi một số bài trong batch bị paywall/failed)
        if (CRAWLER_DIR / f"{batch_name}.json").is_file():
            return 0
        return proc.returncode or 1
    finally:
        if job_key:
            _cleanup_job_key_from_minio(job_key)


if __name__ == "__main__":
    raise SystemExit(main())
