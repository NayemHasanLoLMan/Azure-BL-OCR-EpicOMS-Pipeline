import csv
import io
import logging
import os
import queue
import threading
import time
from datetime import datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

from openai import AuthenticationError, NotFoundError, PermissionDeniedError
import requests

from backend.erp_rpa import ERPPortalSession, LoginRejectedError
from backend.sharepoint import (
    SharePointAuthError,
    SharePointClient,
    SharePointError,
    SharePointNotFoundError,
    SharePointPermissionError,
    create_sharepoint_client,
    join_rel_path,
    normalize_rel_path,
)
from backend.store import EventBus, PipelineStore, utc_now
from ocr import (
    DEFAULT_MAX_PDF_MB,
    InvalidDocumentError,
    create_client,
    load_config,
    load_dotenv,
    parse_document_bytes,
    resolve_project_path,
)
from pipeline import INVOICE_PROMPT, InvoiceExtraction, build_bl_filename, clean_invoice_numbers

PIPELINE_REPORT_FIELDS = [
    "job_id",
    "source_file",
    "status",
    "current_step",
    "error_type",
    "error_code",
    "retry_count",
    "invoice_numbers",
    "renamed_file",
    "output_path",
    "epicoms_status",
    "epicoms_reference",
    "ocr_duration_ms",
    "rpa_duration_ms",
    "screenshot_path",
    "manual_override",
    "error_message",
    "updated_at",
]

MONTHLY_FIELDS = ["Month", "Total runs", "Successful", "Failed", "Hours saved", "Remarks"]


class PipelineEngine:
    """Dual-queue RPA/OCR engine: SharePoint Graph API storage + parallel Azure OCR + persistent ERP RPA."""

    def __init__(
        self,
        config: dict[str, Any] | None = None,
        sharepoint: SharePointClient | None = None,
    ) -> None:
        self.config = config or load_config()
        paths = self.config.get("paths", {})
        pipe = self.config.get("pipeline", {})
        retry = self.config.get("retry", {})
        watcher = self.config.get("watcher", {})
        log_cfg = self.config.get("logging", {})
        api_cfg = self.config.get("api", {})

        # SharePoint document library folders (relative to SHAREPOINT_BASE_FOLDER)
        self.watch_folder = normalize_rel_path(paths.get("input_dir", "Input"))
        self.archive_folder = normalize_rel_path(paths.get("archive_dir", "Archive"))
        self.success_folder = normalize_rel_path(paths.get("success_dir", "Success"))
        self.fail_folder = normalize_rel_path(paths.get("fail_dir", "Fail"))
        self.logs_folder = normalize_rel_path(paths.get("logs_dir", "Logs"))
        self.reports_folder = normalize_rel_path(paths.get("reports_dir", "Output"))
        self.monthly_report_folder = normalize_rel_path(paths.get("monthly_report_dir", "MonthlyReport"))

        # Local-only operational dirs: SQLite WAL DB, rotating service log, and ephemeral Playwright upload staging
        self.local_logs_dir = resolve_project_path(paths.get("logs_dir", "Logs"))
        self.db_path = resolve_project_path(api_cfg.get("db_path", "Logs/pipeline_state.db"))
        self.work_dir = self.local_logs_dir / ".sp_work"
        self.reports_fallback_dir = self.local_logs_dir / "reports_fallback"

        self.sp = sharepoint or create_sharepoint_client(self.config)

        self.filename_prefix = str(pipe.get("filename_prefix", "BL-"))
        self.move_files = bool(pipe.get("move_files", False))
        self.workers = max(1, int(pipe.get("workers", 4)))
        self.max_pdf_mb = float(pipe.get("max_pdf_mb", DEFAULT_MAX_PDF_MB))

        self.ocr_max_attempts = max(1, int(retry.get("ocr_max_attempts", 2)))
        self.rpa_max_attempts = max(1, int(retry.get("rpa_max_attempts", 3)))
        self.backoff_base_seconds = max(0.0, float(retry.get("backoff_base_seconds", 3.0)))
        self.pause_on_auth_failure = bool(retry.get("pause_on_auth_failure", True))

        self.poll_interval = float(watcher.get("poll_interval_seconds", 3))
        self.stability_wait = float(watcher.get("stability_wait_seconds", 1.0))
        self.default_scan_existing = bool(watcher.get("scan_existing_on_start", False))

        self.log_max_bytes = int(log_cfg.get("max_bytes", 5 * 1024 * 1024))
        self.log_backup_count = int(log_cfg.get("backup_count", 10))

        self.epicoms_cfg = self.config.get("epicoms", {})
        self.rpa_idle_close_seconds = float(
            self.epicoms_cfg.get("rpa", {}).get("session_idle_close_seconds", 120)
        )

        self.local_logs_dir.mkdir(parents=True, exist_ok=True)
        self.work_dir.mkdir(parents=True, exist_ok=True)

        self.store = PipelineStore(self.db_path)
        self.events = EventBus()
        self._logger = self._build_file_logger()

        self._state_lock = threading.RLock()
        self._fs_lock = threading.Lock()
        self._rpa_lock = threading.Lock()
        self._scan_lock = threading.Lock()
        self._state = "IDLE"
        self._stop_event = threading.Event()
        self._pause_event = threading.Event()

        # Dual queues: parallel OCR workers never stall behind serialized single-session ERP RPA uploads
        self._ocr_queue: queue.Queue[tuple[str, str]] = queue.Queue()
        self._rpa_queue: queue.Queue[str] = queue.Queue()
        self._in_queue: set[str] = set()

        self._seen_on_start: set[str] = set()
        self._pending_files: dict[str, tuple[int, str, float]] = {}
        self._watch_dir_missing = False

        self._watcher_thread: threading.Thread | None = None
        self._ocr_threads: list[threading.Thread] = []
        self._rpa_thread: threading.Thread | None = None
        self._rpa_session: ERPPortalSession | None = None

        self._client = None
        self._deployment: str | None = None
        self._closed = False

    def _build_file_logger(self) -> logging.Logger:
        log_file = self.local_logs_dir / "backend_pipeline.log"
        logger = logging.getLogger(f"backend_pipeline_{id(self)}")
        logger.setLevel(logging.INFO)
        logger.propagate = False
        handler = RotatingFileHandler(
            log_file,
            maxBytes=self.log_max_bytes,
            backupCount=self.log_backup_count,
            encoding="utf-8",
        )
        handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
        logger.addHandler(handler)
        return logger

    def _get_azure_client(self):
        with self._state_lock:
            if self._client is None or self._deployment is None:
                self._client, self._deployment = create_client(self.config)
            return self._client, self._deployment

    @property
    def state(self) -> str:
        with self._state_lock:
            return self._state

    def _emit(
        self,
        event_type: str,
        step: str,
        message: str,
        level: str = "INFO",
        job: dict[str, Any] | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        job_id = job["job_id"] if job else None
        source_file = job["source_file"] if job else None
        log_entry = self.store.add_log(
            step=step,
            level=level,
            message=message,
            job_id=job_id,
            source_file=source_file,
            details=details,
        )
        log_fn = getattr(self._logger, level.lower(), self._logger.info)
        prefix = f"[{job_id} | {source_file}] " if job_id else ""
        log_fn("%s%s: %s", prefix, step, message)
        self.events.publish(
            {
                "event": event_type,
                "timestamp": log_entry["created_at"],
                "pipeline_state": self.state,
                "job_id": job_id,
                "source_file": source_file,
                "step": step,
                "status": job["status"] if job else self.state,
                "level": level,
                "message": message,
                "details": details or {},
            }
        )

    def _record_step(
        self,
        job_id: str,
        step: str,
        step_status: str,
        message: str,
        level: str = "INFO",
        job_updates: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        duration_ms: int | None = None,
    ) -> dict[str, Any]:
        updates = {"current_step": step, **(job_updates or {})}
        job = self.store.update_job(job_id, **updates)
        self.store.add_step(
            job_id=job_id,
            step=step,
            status=step_status,
            message=message,
            metadata=metadata,
            duration_ms=duration_ms,
        )
        self._emit(
            event_type="step_update",
            step=step,
            message=message,
            level=level,
            job=job,
            details={"step_status": step_status, "duration_ms": duration_ms, **(metadata or {})},
        )
        return job  # type: ignore[return-value]

    @staticmethod
    def _fingerprint(item: dict[str, Any]) -> str:
        version_tag = item.get("eTag") or item.get("lastModifiedDateTime") or ""
        return f"sp://{item['id']}|{item['size']}|{version_tag}"

    def check_sharepoint_health(self) -> dict[str, Any]:
        try:
            return self.sp.health_check(self.watch_folder)
        except Exception as exc:
            return {
                "connected": False,
                "site_url": self.sp.site_url,
                "folder": self.sp.full_path(self.watch_folder),
                "error": str(exc),
            }

    def _sleep_interruptible(self, seconds: float) -> bool:
        """Sleep up to `seconds`, returning False early if pipeline stop was requested."""
        if seconds <= 0:
            return not self._stop_event.is_set()
        return not self._stop_event.wait(seconds)

    # ---------- Pipeline Lifecycle Controls ----------

    def start(self, input_dir: str | None = None, scan_existing: bool | None = None) -> dict[str, Any]:
        with self._state_lock:
            if input_dir:
                target = normalize_rel_path(input_dir)
                if not self.sp.folder_exists(target):
                    raise FileNotFoundError(f"SharePoint watch folder not found: {self.sp.display_path(target)}")
                self.watch_folder = target

            if self._state == "RUNNING":
                return self.get_status()
            if self._state == "PAUSED":
                return self.resume()

            if not self.sp.folder_exists(self.watch_folder):
                raise FileNotFoundError(f"SharePoint watch folder not found: {self.sp.display_path(self.watch_folder)}")

            should_scan = self.default_scan_existing if scan_existing is None else scan_existing
            self._seen_on_start.clear()
            self._pending_files.clear()
            if not should_scan:
                for item in self.sp.list_files(self.watch_folder, exts={".pdf"}):
                    self._seen_on_start.add(self._fingerprint(item))

            self._stop_event.clear()
            self._pause_event.set()
            self._state = "RUNNING"

            self._ocr_threads = [
                threading.Thread(target=self._ocr_worker_loop, name=f"ocr-worker-{i+1}", daemon=True)
                for i in range(self.workers)
            ]
            for t in self._ocr_threads:
                t.start()

            self._rpa_thread = threading.Thread(target=self._rpa_worker_loop, name="erp-rpa-worker", daemon=True)
            self._rpa_thread.start()

            self._watcher_thread = threading.Thread(target=self._watcher_loop, name="sharepoint-watcher", daemon=True)
            self._watcher_thread.start()

        recovered = self._recover_unfinished_jobs()
        watch_display = self.sp.display_path(self.watch_folder)
        self._emit(
            "pipeline_state",
            "PIPELINE_STARTED",
            f"Pipeline started watching {watch_display} (scan_existing={should_scan}, workers={self.workers}, recovered={recovered})",
            details={"watch_dir": watch_display, "scan_existing": should_scan, "recovered": recovered},
        )
        return self.get_status()

    def _recover_unfinished_jobs(self) -> int:
        recovered = 0
        for job in self.store.list_incomplete_jobs():
            job_id = job["job_id"]
            output_path = job.get("output_path")
            if job.get("renamed_file") and output_path and self.sp.file_exists(output_path):
                self._enqueue_rpa(job_id)
            else:
                self._enqueue_ocr(job_id, "OCR")
            recovered += 1
        return recovered

    def pause(self, reason: str = "Pipeline paused; in-flight steps will finish cleanly.") -> dict[str, Any]:
        with self._state_lock:
            if self._state != "RUNNING":
                return self.get_status()
            self._pause_event.clear()
            self._state = "PAUSED"
        self._emit("pipeline_state", "PIPELINE_PAUSED", reason, level="WARNING")
        return self.get_status()

    def resume(self) -> dict[str, Any]:
        with self._state_lock:
            if self._state != "PAUSED":
                return self.get_status()
            self._state = "RUNNING"
            self._pause_event.set()
        self._emit("pipeline_state", "PIPELINE_RESUMED", "Pipeline resumed.")
        return self.get_status()

    def stop(self) -> dict[str, Any]:
        with self._state_lock:
            if self._state == "IDLE":
                return self.get_status()
            self._state = "STOPPING"
            self._stop_event.set()
            self._pause_event.set()
            threads = (
                ([self._watcher_thread] if self._watcher_thread else [])
                + ([self._rpa_thread] if self._rpa_thread else [])
                + list(self._ocr_threads)
            )

        for t in threads:
            if t and t.is_alive():
                t.join(timeout=8.0)

        self._close_rpa_session()
        with self._state_lock:
            self._watcher_thread = None
            self._rpa_thread = None
            self._ocr_threads = []
            self._in_queue.clear()
            self._state = "IDLE"

        self._emit("pipeline_state", "PIPELINE_STOPPED", "Pipeline stopped.")
        return self.get_status()

    def shutdown(self) -> None:
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
        self.stop()
        self.sp.close()
        self.store.close()
        for handler in list(self._logger.handlers):
            handler.close()
            self._logger.removeHandler(handler)

    def _close_rpa_session(self) -> None:
        with self._rpa_lock:
            if self._rpa_session is not None:
                self._rpa_session.close()
                self._rpa_session = None

    # ---------- SharePoint Folder Watching & Stability Check ----------

    def scan_folder(
        self,
        include_existing: bool = True,
        max_files: int | None = None,
        non_blocking_stability: bool = False,
    ) -> list[dict[str, Any]]:
        try:
            items = self.sp.list_files(self.watch_folder, exts={".pdf"})
        except SharePointNotFoundError as exc:
            raise FileNotFoundError(
                f"SharePoint watch folder not found: {self.sp.display_path(self.watch_folder)}"
            ) from exc

        with self._scan_lock:
            now = time.monotonic()
            active_ids = {it["id"] for it in items}
            for stale_id in list(self._pending_files):
                if stale_id not in active_ids:
                    self._pending_files.pop(stale_id, None)

            detected: list[dict[str, Any]] = []
            for item in items:
                if max_files is not None and len(detected) >= max_files:
                    break
                size = int(item.get("size", 0))
                if size <= 0:
                    continue
                item_id = item["id"]
                etag = item.get("eTag") or item.get("lastModifiedDateTime") or ""
                fp = self._fingerprint(item)

                if not include_existing and fp in self._seen_on_start:
                    continue
                if self.store.has_fingerprint(fp):
                    self._pending_files.pop(item_id, None)
                    continue

                if non_blocking_stability and self.stability_wait > 0:
                    prev = self._pending_files.get(item_id)
                    if prev is None or prev[0] != size or prev[1] != etag:
                        self._pending_files[item_id] = (size, etag, now)
                        continue
                    if (now - prev[2]) < self.stability_wait:
                        continue
                    self._pending_files.pop(item_id, None)
                elif self.stability_wait > 0:
                    time.sleep(self.stability_wait)
                    try:
                        refreshed = self.sp.get_item(item["path"])
                        if refreshed["size"] != size or (refreshed.get("eTag") or "") != (item.get("eTag") or ""):
                            continue
                    except SharePointNotFoundError:
                        continue

                job = self._enqueue_pdf(item, fp, trigger="sharepoint_watcher" if not include_existing else "manual_scan")
                detected.append(job)
            return detected

    def enqueue_single_file(self, remote_path: str, force: bool = False) -> dict[str, Any]:
        rel = normalize_rel_path(remote_path)
        if not rel:
            raise ValueError("file_path cannot be empty.")
        if "/" not in rel:
            rel = join_rel_path(self.watch_folder, rel)
        if Path(rel).suffix.lower() != ".pdf":
            raise ValueError(f"Only PDF files are supported, got '{Path(rel).suffix}'")
        try:
            item = self.sp.get_item(rel)
        except SharePointNotFoundError as exc:
            raise FileNotFoundError(f"PDF not found in SharePoint: {self.sp.display_path(rel)}") from exc
        if item["is_folder"]:
            raise ValueError(f"SharePoint path is a folder, not a PDF: {rel}")

        fp = self._fingerprint(item)
        if force:
            fp = f"{fp}|manual|{time.time_ns()}"
        return self._enqueue_pdf(item, fp, trigger="api_trigger")

    def upload_and_enqueue_pdf(self, safe_filename: str, content: bytes) -> dict[str, Any]:
        with self._fs_lock:
            dest_rel = self.sp.unique_remote_path(self.watch_folder, safe_filename)
            item = self.sp.upload_bytes(dest_rel, content, content_type="application/pdf")
        fp = f"{self._fingerprint(item)}|upload|{time.time_ns()}"
        return self._enqueue_pdf(item, fp, trigger="api_upload")

    def _enqueue_pdf(self, item: dict[str, Any], fingerprint: str, trigger: str) -> dict[str, Any]:
        rel_path = item["path"]
        display = self.sp.display_path(rel_path)
        job = self.store.create_job(source_file=item["name"], source_path=rel_path, fingerprint=fingerprint)
        self._record_step(
            job["job_id"],
            step="FILE_DETECTED",
            step_status="completed",
            message=f"Detected PDF '{item['name']}' in {display}",
            job_updates={"status": "QUEUED"},
            metadata={"trigger": trigger, "source_path": display, "size_bytes": item["size"], "sharepoint_item_id": item["id"]},
        )
        self._enqueue_ocr(job["job_id"], start_from="OCR")
        return self.store.get_job(job["job_id"], include_steps=True)  # type: ignore[return-value]

    def _enqueue_ocr(self, job_id: str, start_from: str) -> None:
        if self.state in {"RUNNING", "PAUSED"}:
            with self._state_lock:
                if job_id in self._in_queue:
                    return
                self._in_queue.add(job_id)
            self._ocr_queue.put((job_id, start_from))
        else:
            threading.Thread(
                target=self._run_full_on_demand,
                args=(job_id, start_from),
                daemon=True,
            ).start()

    def _enqueue_rpa(self, job_id: str) -> None:
        if self.state in {"RUNNING", "PAUSED"}:
            self._rpa_queue.put(job_id)
        else:
            threading.Thread(
                target=self._inject_to_epicoms_with_retry,
                args=(job_id, False, None),
                daemon=True,
            ).start()

    def _run_full_on_demand(self, job_id: str, start_from: str) -> None:
        if self._process_ocr_and_rename(job_id, start_from, respect_pause=False):
            self._inject_to_epicoms_with_retry(job_id, respect_pause=False, shared_session=None)

    # ---------- Worker Loops ----------

    def _watcher_loop(self) -> None:
        while not self._stop_event.is_set():
            if not self._pause_event.is_set():
                self._stop_event.wait(0.5)
                continue
            try:
                self.scan_folder(include_existing=False, non_blocking_stability=True)
                if self._watch_dir_missing:
                    self._watch_dir_missing = False
                    watch_display = self.sp.display_path(self.watch_folder)
                    self._emit(
                        "pipeline_state",
                        "WATCH_FOLDER_RECOVERED",
                        f"SharePoint watch folder reconnected: {watch_display}",
                        details={"watch_dir": watch_display},
                    )
            except SharePointAuthError as exc:
                self._emit(
                    "pipeline_error",
                    "SHAREPOINT_AUTH_FAILED",
                    f"SharePoint authentication failed: {exc}",
                    level="ERROR",
                    details={"error_code": exc.error_code},
                )
                if self.pause_on_auth_failure and self.state == "RUNNING":
                    self.pause(f"Auto-paused pipeline: SharePoint authentication failed ({exc}).")
            except (FileNotFoundError, SharePointError) as exc:
                if not self._watch_dir_missing:
                    self._watch_dir_missing = True
                    watch_display = self.sp.display_path(self.watch_folder)
                    self._emit(
                        "pipeline_error",
                        "WATCH_FOLDER_UNAVAILABLE",
                        f"SharePoint watch folder unavailable ({watch_display}): {exc}",
                        level="ERROR",
                        details={"error_code": getattr(exc, "error_code", "WATCH_FOLDER_UNAVAILABLE"), "watch_dir": watch_display},
                    )
            except Exception as exc:
                self._emit("pipeline_error", "WATCHER_ERROR", f"SharePoint folder scan error: {exc}", level="ERROR")
            self._stop_event.wait(self.poll_interval)

    def _ocr_worker_loop(self) -> None:
        while not self._stop_event.is_set():
            if not self._pause_event.is_set():
                self._stop_event.wait(0.5)
                continue
            try:
                job_id, start_from = self._ocr_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                ready_for_rpa = self._process_ocr_and_rename(job_id, start_from, respect_pause=True)
                if ready_for_rpa and not self._stop_event.is_set():
                    self._rpa_queue.put(job_id)
            finally:
                with self._state_lock:
                    self._in_queue.discard(job_id)
                self._ocr_queue.task_done()

    def _rpa_worker_loop(self) -> None:
        last_activity = time.monotonic()
        while not self._stop_event.is_set():
            if not self._pause_event.is_set():
                self._stop_event.wait(0.5)
                continue
            try:
                job_id = self._rpa_queue.get(timeout=0.5)
            except queue.Empty:
                # Release Edge RAM when idle beyond configured threshold
                if (
                    self._rpa_session is not None
                    and self._rpa_session.is_open
                    and (time.monotonic() - last_activity) >= self.rpa_idle_close_seconds
                ):
                    self._close_rpa_session()
                    self._emit("pipeline_state", "RPA_SESSION_CLOSED", "Closed idle Edge RPA session to free memory.")
                continue
            try:
                last_activity = time.monotonic()
                session = self._get_or_create_rpa_session() if self._epicoms_mode() == "rpa" else None
                self._inject_to_epicoms_with_retry(job_id, respect_pause=True, shared_session=session)
                last_activity = time.monotonic()
            finally:
                self._rpa_queue.task_done()

        self._close_rpa_session()

    def _epicoms_mode(self) -> str:
        return str(self.epicoms_cfg.get("mode", "rpa")).lower()

    def _get_or_create_rpa_session(self) -> ERPPortalSession:
        with self._rpa_lock:
            if self._rpa_session is None:
                self._rpa_session = ERPPortalSession(self.config, sharepoint=self.sp)
            return self._rpa_session

    def _wait_if_paused(self, job_id: str, respect_pause: bool) -> bool:
        if not respect_pause:
            return not self._stop_event.is_set()
        if not self._pause_event.is_set() and not self._stop_event.is_set():
            self.store.update_job(job_id, status="PAUSED")
            while not self._pause_event.is_set() and not self._stop_event.is_set():
                time.sleep(0.25)
            if not self._stop_event.is_set():
                self.store.update_job(job_id, status="RUNNING")
        return not self._stop_event.is_set()

    # ---------- Stage 1-3: OCR (with Retry) -> Validate -> Rename ----------

    def _process_ocr_and_rename(self, job_id: str, start_from: str, respect_pause: bool) -> bool:
        job = self.store.get_job(job_id)
        if not job:
            return False

        if start_from == "OCR":
            if not self._wait_if_paused(job_id, respect_pause):
                return False

            source_rel_path = self._resolve_existing_pdf(job)
            self._record_step(
                job_id,
                step="OCR_STARTED",
                step_status="started",
                message=f"Starting Azure OpenAI OCR for '{job['source_file']}'",
                job_updates={"status": "RUNNING", "error_type": "", "error_code": "", "error_message": ""},
            )

            invoices: list[str] | None = None
            last_exc: Exception | None = None
            ocr_err_type = "Technical"
            ocr_err_code = "AZURE_TRANSIENT_ERROR"
            ocr_t0 = time.monotonic()

            try:
                pdf_bytes = self.sp.download_bytes(source_rel_path)
            except Exception as exc:
                ocr_ms = int((time.monotonic() - ocr_t0) * 1000)
                err_code = getattr(exc, "error_code", "SHAREPOINT_DOWNLOAD_FAILED")
                self._record_step(
                    job_id,
                    step="EXTRACTION_LOGGED",
                    step_status="failed",
                    message=f"SharePoint download failed ({err_code}): {exc}",
                    level="ERROR",
                    job_updates={
                        "status": "FAIL",
                        "error_type": "Technical",
                        "error_code": err_code,
                        "error_message": str(exc),
                        "ocr_duration_ms": ocr_ms,
                    },
                    metadata={"error_type": "Technical", "error_code": err_code},
                    duration_ms=ocr_ms,
                )
                self._sync_reports(write_failure_report=True)
                return False

            for attempt in range(1, self.ocr_max_attempts + 1):
                if not self._wait_if_paused(job_id, respect_pause):
                    return False

                self._record_step(
                    job_id,
                    step="OCR_RUNNING" if attempt == 1 else "OCR_RETRYING",
                    step_status="running",
                    message=(
                        f"OCR currently running for '{job['source_file']}'"
                        if attempt == 1
                        else f"Retrying OCR for '{job['source_file']}' (attempt {attempt}/{self.ocr_max_attempts})"
                    ),
                    level="INFO" if attempt == 1 else "WARNING",
                    metadata={"attempt": attempt, "max_attempts": self.ocr_max_attempts},
                )
                try:
                    client, deployment = self._get_azure_client()
                    extracted = parse_document_bytes(
                        job["source_file"],
                        pdf_bytes,
                        InvoiceExtraction,
                        INVOICE_PROMPT,
                        client,
                        deployment,
                        max_pdf_mb=self.max_pdf_mb,
                    )
                    invoices = clean_invoice_numbers(extracted.invoice_numbers)
                    last_exc = None
                    break
                except InvalidDocumentError as exc:
                    last_exc = exc
                    ocr_err_type = "Data"
                    ocr_err_code = exc.error_code
                    break
                except (AuthenticationError, PermissionDeniedError, NotFoundError) as exc:
                    last_exc = exc
                    ocr_err_type = "Technical"
                    ocr_err_code = "AZURE_AUTH_FAILED"
                    if self.pause_on_auth_failure and self.state == "RUNNING":
                        self.pause(f"Auto-paused pipeline: Azure OpenAI auth/deployment error ({type(exc).__name__}).")
                    break
                except Exception as exc:
                    last_exc = exc
                    ocr_err_type = "Technical"
                    ocr_err_code = "AZURE_TRANSIENT_ERROR"
                    if attempt < self.ocr_max_attempts:
                        self.store.increment_retry(job_id)
                        wait_s = self.backoff_base_seconds * (2 ** (attempt - 1))
                        self._emit(
                            "step_update",
                            "OCR_RETRYING",
                            f"OCR attempt {attempt} failed ({exc}); backing off {wait_s:.1f}s before retry",
                            level="WARNING",
                            job=self.store.get_job(job_id),
                            details={"attempt": attempt, "backoff_seconds": wait_s, "error_code": ocr_err_code},
                        )
                        if not self._sleep_interruptible(wait_s):
                            return False

            ocr_ms = int((time.monotonic() - ocr_t0) * 1000)
            if last_exc is not None:
                self._record_step(
                    job_id,
                    step="EXTRACTION_LOGGED",
                    step_status="failed",
                    message=f"OCR failed ({ocr_err_code}): {last_exc}",
                    level="WARNING" if ocr_err_type == "Data" else "ERROR",
                    job_updates={"ocr_duration_ms": ocr_ms},
                    metadata={"error_type": ocr_err_type, "error_code": ocr_err_code},
                    duration_ms=ocr_ms,
                )
                self._route_to_fail(
                    job_id, source_rel_path, error_type=ocr_err_type, error_code=ocr_err_code, reason=str(last_exc)
                )
                return False

            invoices = invoices or []
            self._record_step(
                job_id,
                step="EXTRACTION_LOGGED",
                step_status="completed",
                message=f"Extracted invoice number(s): {invoices or 'NONE'} ({ocr_ms} ms)",
                job_updates={"invoice_numbers": invoices, "ocr_duration_ms": ocr_ms},
                metadata={"invoice_numbers": invoices},
                duration_ms=ocr_ms,
            )

            new_name = build_bl_filename(invoices, prefix=self.filename_prefix, suffix=".pdf")
            if not new_name:
                # Data exception: no invoice printed -> human in loop, do not blindly retry
                self._route_to_fail(
                    job_id, source_rel_path, error_type="Data", error_code="OCR_NO_INVOICE", reason="No invoice number found"
                )
                return False

            self._record_step(
                job_id,
                step="VALIDATION_SUCCESS",
                step_status="completed",
                message=f"Validated invoice number(s) -> target filename '{new_name}'",
                metadata={"invoice_numbers": invoices, "target_filename": new_name},
            )
            start_from = "RENAME"

        if start_from == "RENAME":
            if not self._wait_if_paused(job_id, respect_pause):
                return False
            return self._rename_to_success(job_id)

        return True

    @staticmethod
    def _parent_folder(rel_path: str) -> str:
        norm = normalize_rel_path(rel_path)
        return "/".join(norm.split("/")[:-1])

    def _resolve_existing_pdf(self, job: dict[str, Any]) -> str:
        candidates = [job["source_path"]]
        if job.get("output_path"):
            candidates.append(job["output_path"])
        for rel in candidates:
            if not rel:
                continue
            norm = normalize_rel_path(str(rel))
            if self.sp.file_exists(norm):
                return norm
        raise FileNotFoundError(
            f"PDF no longer found in SharePoint for job {job['job_id']}: {self.sp.display_path(job['source_path'])}"
        )

    def _route_to_fail(
        self,
        job_id: str,
        source_rel_path: str,
        error_type: str,
        reason: str,
        error_code: str = "",
    ) -> None:
        dest_rel = source_rel_path
        src_name = normalize_rel_path(source_rel_path).split("/")[-1]
        already_in_fail = self._parent_folder(source_rel_path).lower() == self.fail_folder.lower()
        write_warning = ""
        if not already_in_fail:
            try:
                with self._fs_lock:
                    dest_rel = self.sp.unique_remote_path(self.fail_folder, src_name)
                    target_name = dest_rel.split("/")[-1]
                    if self.move_files:
                        moved = self.sp.move_item(source_rel_path, self.fail_folder, new_name=target_name)
                        dest_rel = moved["path"]
                    else:
                        data = self.sp.download_bytes(source_rel_path)
                        uploaded = self.sp.upload_bytes(dest_rel, data, content_type="application/pdf")
                        dest_rel = uploaded["path"]
            except SharePointPermissionError as exc:
                dest_rel = source_rel_path
                write_warning = f" (SharePoint write pending: {exc})"
            except Exception as exc:
                dest_rel = source_rel_path
                write_warning = f" (Could not move to Fail/: {exc})"

        self._record_step(
            job_id,
            step="VALIDATION_FAILED",
            step_status="failed",
            message=f"Routed to Fail/ ({error_type}/{error_code}): {reason}{write_warning}",
            level="WARNING" if error_type == "Data" else "ERROR",
            job_updates={
                "status": "FAIL",
                "output_path": dest_rel,
                "epicoms_status": "SKIPPED",
                "error_type": error_type,
                "error_code": error_code,
                "error_message": f"{reason}{write_warning}",
            },
            metadata={
                "error_type": error_type,
                "error_code": error_code,
                "fail_path": self.sp.display_path(dest_rel),
                "reason": reason,
            },
        )
        self._sync_reports(write_failure_report=True)

    def _rename_to_success(self, job_id: str) -> bool:
        job = self.store.get_job(job_id)
        if not job:
            return False
        new_name = build_bl_filename(job["invoice_numbers"], prefix=self.filename_prefix, suffix=".pdf")
        if not new_name:
            self._record_step(
                job_id,
                step="VALIDATION_FAILED",
                step_status="failed",
                message="Cannot rename: no valid invoice number after sanitization",
                level="WARNING",
                job_updates={"status": "FAIL", "error_type": "Data", "error_message": "Invalid invoice number"},
            )
            self._sync_reports(write_failure_report=True)
            return False

        self._record_step(
            job_id,
            step="RENAMING",
            step_status="running",
            message=f"Renaming '{job['source_file']}' to '{new_name}' in SharePoint",
            job_updates={"status": "RUNNING"},
            metadata={"target_filename": new_name},
        )
        t0 = time.monotonic()
        try:
            source_rel = self._resolve_existing_pdf(job)
            src_name = source_rel.split("/")[-1]
            src_parent = self._parent_folder(source_rel).lower()
            old_fail_rel = normalize_rel_path(job["output_path"]) if job.get("output_path") else None
            archived_rel: str | None = None

            raw_bytes = self.sp.download_bytes(source_rel)
            with self._fs_lock:
                dest_rel = self.sp.unique_remote_path(self.success_folder, new_name)
                uploaded = self.sp.upload_bytes(dest_rel, raw_bytes, content_type="application/pdf")
                dest_rel = uploaded["path"]
                dest_name = uploaded["name"]

                # Archive original PDF out of Input/ (or Fail/ on manual rescue) so originals are never lost
                is_from_fail = src_parent == self.fail_folder.lower()
                is_from_watch = src_parent == self.watch_folder.lower()
                if (self.move_files and is_from_watch) or is_from_fail:
                    arch_candidate = self.sp.unique_remote_path(self.archive_folder, src_name)
                    moved = self.sp.move_item(source_rel, self.archive_folder, new_name=arch_candidate.split("/")[-1])
                    archived_rel = moved["path"]

                if (
                    old_fail_rel
                    and self._parent_folder(old_fail_rel).lower() == self.fail_folder.lower()
                    and old_fail_rel.lower() != dest_rel.lower()
                    and old_fail_rel.lower() != source_rel.lower()
                ):
                    self.sp.delete_item(old_fail_rel)

            duration_ms = int((time.monotonic() - t0) * 1000)
            self._record_step(
                job_id,
                step="RENAMED",
                step_status="completed",
                message=f"Renamed & saved to Success/{dest_name}"
                + (f" (archived original to Archive/{archived_rel.split('/')[-1]})" if archived_rel else ""),
                job_updates={
                    "renamed_file": dest_name,
                    "output_path": dest_rel,
                    "error_type": "",
                    "error_code": "",
                    "error_message": "",
                },
                metadata={
                    "renamed_file": dest_name,
                    "output_path": self.sp.display_path(dest_rel),
                    "archived_path": self.sp.display_path(archived_rel) if archived_rel else None,
                },
                duration_ms=duration_ms,
            )
            return True
        except Exception as exc:
            duration_ms = int((time.monotonic() - t0) * 1000)
            err_code = getattr(exc, "error_code", "SHAREPOINT_RENAME_FAILED")
            self._record_step(
                job_id,
                step="RENAMING",
                step_status="failed",
                message=f"Rename failed ({err_code}): {exc}",
                level="ERROR",
                job_updates={
                    "status": "FAIL",
                    "error_type": "Technical",
                    "error_code": err_code,
                    "error_message": str(exc),
                },
                metadata={"error_code": err_code},
                duration_ms=duration_ms,
            )
            self._sync_reports(write_failure_report=True)
            return False

    # ---------- Stage 4: EpicOMS / ERP RPA Injection (with Smart Retries & Auth Circuit Breaker) ----------

    def _inject_to_epicoms_with_retry(
        self,
        job_id: str,
        respect_pause: bool,
        shared_session: ERPPortalSession | None,
        on_existing_bl: str | None = None,
    ) -> None:
        if not self._wait_if_paused(job_id, respect_pause):
            return
        job = self.store.get_job(job_id)
        if not job or not job.get("output_path"):
            return

        remote_rel_path = normalize_rel_path(str(job["output_path"]))
        file_name = job.get("renamed_file") or remote_rel_path.split("/")[-1]
        mode = self._epicoms_mode()
        max_attempts = self.rpa_max_attempts if mode in {"rpa", "http"} else 1

        self._record_step(
            job_id,
            step="EPICOM_INJECTION_STARTED",
            step_status="running",
            message=f"Injecting '{file_name}' into EpicOMS (mode={mode})",
            job_updates={"status": "RUNNING", "epicoms_status": "INJECTING", "error_type": "", "error_code": "", "error_message": ""},
            metadata={"mode": mode, "file": file_name, "invoice_numbers": job["invoice_numbers"]},
        )

        t0 = time.monotonic()
        last_exc: Exception | None = None
        last_shot: str | None = None
        ref: str | None = None
        result_status = "uploaded"

        for attempt in range(1, max_attempts + 1):
            if not self._wait_if_paused(job_id, respect_pause):
                return
            if attempt > 1:
                self._record_step(
                    job_id,
                    step="RPA_RETRYING",
                    step_status="running",
                    message=f"Retrying EpicOMS {mode.upper()} injection for '{file_name}' (attempt {attempt}/{max_attempts})",
                    level="WARNING",
                    metadata={"mode": mode, "attempt": attempt, "max_attempts": max_attempts},
                )
            try:
                ref, last_shot, result_status = self._execute_epicoms_once(
                    job_id, job, remote_rel_path, file_name, mode, shared_session, on_existing_bl=on_existing_bl
                )
                last_exc = None
                break
            except Exception as exc:
                last_exc = exc
                last_shot = getattr(exc, "screenshot_path", last_shot)
                retryable = getattr(exc, "retryable", not isinstance(exc, ValueError))

                # Auth circuit breaker: never hammer ERP login with bad credentials and lock out the account
                if isinstance(exc, LoginRejectedError):
                    if shared_session is not None:
                        shared_session.close()
                    if self.pause_on_auth_failure and self.state == "RUNNING":
                        self.pause("Auto-paused pipeline: ERP login rejected (auth circuit breaker).")
                    break

                if not retryable or attempt >= max_attempts:
                    break

                # Transient technical error: reset RPA browser session and back off before retrying
                self.store.increment_retry(job_id)
                if shared_session is not None:
                    shared_session.close()
                wait_s = self.backoff_base_seconds * (2 ** (attempt - 1))
                self._emit(
                    "step_update",
                    "RPA_RETRYING",
                    f"EpicOMS {mode.upper()} attempt {attempt} failed ({exc}); backing off {wait_s:.1f}s",
                    level="WARNING",
                    job=self.store.get_job(job_id),
                    details={
                        "attempt": attempt,
                        "backoff_seconds": wait_s,
                        "error_code": getattr(exc, "error_code", "ERP_RPA_ERROR"),
                        "screenshot_path": last_shot,
                    },
                )
                if not self._sleep_interruptible(wait_s):
                    return

        rpa_ms = int((time.monotonic() - t0) * 1000)
        if last_exc is None and ref is not None:
            if result_status == "skipped_already_uploaded":
                self._record_step(
                    job_id,
                    step="EPICOM_SKIPPED",
                    step_status="completed",
                    message=f"Skipped '{file_name}': Original BL already uploaded on ERP ({ref})",
                    level="WARNING",
                    job_updates={
                        "status": "SKIPPED",
                        "epicoms_status": "SKIPPED",
                        "epicoms_reference": ref,
                        "rpa_duration_ms": rpa_ms,
                        "screenshot_path": last_shot,
                        "error_type": "Data",
                        "error_code": "ERP_BL_ALREADY_UPLOADED",
                        "error_message": "Original BL already uploaded on ERP; skipped per policy.",
                    },
                    metadata={"mode": mode, "epicoms_reference": ref, "screenshot_path": last_shot},
                    duration_ms=rpa_ms,
                )
                self._sync_reports(write_failure_report=False)
                return

            self._record_step(
                job_id,
                step="EPICOM_INJECTED",
                step_status="completed",
                message=f"Injected '{file_name}' into EpicOMS (ref={ref}, mode={mode})",
                job_updates={
                    "status": "SUCCESS",
                    "epicoms_status": "INJECTED",
                    "epicoms_reference": ref,
                    "rpa_duration_ms": rpa_ms,
                    "screenshot_path": last_shot,
                    "error_type": "",
                    "error_code": "",
                    "error_message": "",
                },
                metadata={"mode": mode, "epicoms_reference": ref, "screenshot_path": last_shot},
                duration_ms=rpa_ms,
            )
            self._sync_reports(write_failure_report=False)
            return

        err_type = getattr(last_exc, "error_type", "Technical")
        err_code = getattr(last_exc, "error_code", "ERP_RPA_ERROR")
        self._record_step(
            job_id,
            step="EPICOM_FAILED",
            step_status="failed",
            message=f"EpicOMS injection failed ({err_type}/{err_code}): {last_exc}",
            level="WARNING" if err_type == "Data" else "ERROR",
            job_updates={
                "status": "FAIL",
                "epicoms_status": "FAILED",
                "error_type": err_type,
                "error_code": err_code,
                "error_message": str(last_exc),
                "rpa_duration_ms": rpa_ms,
                "screenshot_path": last_shot,
            },
            metadata={"mode": mode, "error_type": err_type, "error_code": err_code, "screenshot_path": last_shot},
            duration_ms=rpa_ms,
        )
        self._sync_reports(write_failure_report=True)

    def _execute_epicoms_once(
        self,
        job_id: str,
        job: dict[str, Any],
        remote_rel_path: str,
        file_name: str,
        mode: str,
        shared_session: ERPPortalSession | None,
        on_existing_bl: str | None = None,
    ) -> tuple[str, str | None, str]:
        first_inv = job["invoice_numbers"][0] if job["invoice_numbers"] else ""

        if mode == "rpa":
            def on_rpa_step(rpa_step: str, msg: str, meta: dict[str, Any]) -> None:
                self._record_step(
                    job_id,
                    step=rpa_step,
                    step_status="running",
                    message=msg,
                    job_updates={"status": "RUNNING", "epicoms_status": "INJECTING"},
                    metadata={"mode": "rpa", **meta},
                )

            # Playwright file upload requires a local file path; stage from SharePoint and delete right after upload
            staged_dir = self.work_dir / job_id
            staged_path = staged_dir / file_name
            self.sp.download_to_file(remote_rel_path, staged_path)
            try:
                with self._rpa_lock:
                    owns_session = shared_session is None
                    session = shared_session or ERPPortalSession(self.config, sharepoint=self.sp)
                    try:
                        res = session.upload_bl(
                            pdf_path=staged_path,
                            invoice_number=first_inv,
                            on_existing_bl=on_existing_bl,
                            on_step=on_rpa_step,
                        )
                        return str(res["reference_id"]), res.get("screenshot_path"), str(res.get("status", "uploaded"))
                    finally:
                        if owns_session:
                            session.close()
            finally:
                staged_path.unlink(missing_ok=True)
                try:
                    staged_dir.rmdir()
                except OSError:
                    pass

        if mode == "http":
            endpoint = str(self.epicoms_cfg.get("endpoint_url", "")).strip()
            if not endpoint:
                raise ValueError("epicoms.endpoint_url is empty in Config/config.json")
            load_dotenv()
            api_key = os.environ.get(str(self.epicoms_cfg.get("api_key_env_var", "EPICOMS_API_KEY")))
            headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
            timeout = float(self.epicoms_cfg.get("timeout_seconds", 30))
            pdf_bytes = self.sp.download_bytes(remote_rel_path)
            resp = requests.post(
                endpoint,
                headers=headers,
                files={"file": (file_name, io.BytesIO(pdf_bytes), "application/pdf")},
                data={
                    "invoice_number": "; ".join(job["invoice_numbers"]),
                    "bl_filename": file_name,
                    "source_file": job["source_file"],
                    "job_id": job_id,
                },
                timeout=timeout,
            )
            resp.raise_for_status()
            body = resp.json() if "application/json" in resp.headers.get("content-type", "") else {}
            return str(body.get("reference_id") or body.get("id") or f"HTTP-{resp.status_code}"), None, "uploaded"

        raise ValueError(f"Unsupported epicoms.mode '{mode}'. Use 'rpa' or 'http'.")

    # ---------- Manual Intervention ----------

    def intervene(
        self,
        job_id: str,
        action: str,
        invoice_numbers: list[str] | None = None,
        note: str = "",
        proceed_to_epicoms: bool = True,
        force_overwrite: bool = False,
    ) -> dict[str, Any]:
        job = self.store.get_job(job_id)
        if not job:
            raise KeyError(f"Job not found: {job_id}")

        action_norm = action.strip().lower()
        existing_policy = "overwrite" if force_overwrite else None

        if action_norm == "override_invoice":
            cleaned_invoices = clean_invoice_numbers(invoice_numbers or [])
            if not cleaned_invoices or not build_bl_filename(cleaned_invoices, prefix=self.filename_prefix):
                raise ValueError("override_invoice requires at least one valid invoice number.")
            self._record_step(
                job_id,
                step="MANUAL_INTERVENTION",
                step_status="manual",
                message=f"Manual invoice override -> {cleaned_invoices}. {note}".strip(),
                job_updates={
                    "status": "RUNNING",
                    "invoice_numbers": cleaned_invoices,
                    "manual_override": 1,
                    "error_type": "",
                    "error_code": "",
                    "error_message": "",
                },
                metadata={"action": action_norm, "invoice_numbers": cleaned_invoices, "force_overwrite": force_overwrite, "note": note},
            )
            if self._rename_to_success(job_id):
                if proceed_to_epicoms:
                    self._inject_to_epicoms_with_retry(
                        job_id, respect_pause=False, shared_session=None, on_existing_bl=existing_policy
                    )
                else:
                    self.store.update_job(job_id, status="SUCCESS", epicoms_status="SKIPPED")
                    self._sync_reports(write_failure_report=False)
            return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]

        if action_norm == "retry_ocr":
            self._record_step(
                job_id,
                step="MANUAL_INTERVENTION",
                step_status="manual",
                message=f"Manual retry OCR requested. {note}".strip(),
                job_updates={"status": "QUEUED", "error_type": "", "error_code": "", "error_message": ""},
                metadata={"action": action_norm, "note": note},
            )
            self._enqueue_ocr(job_id, start_from="OCR")
            return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]

        if action_norm == "retry_epicoms":
            if not job.get("renamed_file") or not job.get("output_path") or not self.sp.file_exists(job["output_path"]):
                raise ValueError("Cannot retry EpicOMS: renamed PDF does not exist in SharePoint Success/ yet.")
            self._record_step(
                job_id,
                step="MANUAL_INTERVENTION",
                step_status="manual",
                message=f"Manual retry EpicOMS injection requested (force_overwrite={force_overwrite}). {note}".strip(),
                job_updates={"status": "RUNNING", "error_type": "", "error_code": "", "error_message": ""},
                metadata={"action": action_norm, "force_overwrite": force_overwrite, "note": note},
            )
            self._inject_to_epicoms_with_retry(
                job_id, respect_pause=False, shared_session=None, on_existing_bl=existing_policy
            )
            return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]

        if action_norm in {"skip", "mark_failed"}:
            target_status = "SKIPPED" if action_norm == "skip" else "FAIL"
            self._record_step(
                job_id,
                step="MANUAL_INTERVENTION",
                step_status="manual",
                message=f"Operator marked job as {target_status}. {note}".strip(),
                level="WARNING",
                job_updates={
                    "status": target_status,
                    "epicoms_status": "SKIPPED",
                    "manual_override": 1,
                    "error_type": "" if target_status == "SKIPPED" else "Data",
                    "error_message": note or f"Manually marked {target_status}",
                },
                metadata={"action": action_norm, "note": note},
            )
            self._sync_reports(write_failure_report=(target_status == "FAIL"))
            return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]

        raise ValueError(f"Unsupported action '{action}'. Use override_invoice, retry_ocr, retry_epicoms, skip, or mark_failed.")

    # ---------- Governance Reporting & Live Status ----------

    @staticmethod
    def _format_csv_bytes(fieldnames: list[str], rows: list[dict[str, Any]]) -> bytes:
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
        return buf.getvalue().encode("utf-8-sig")

    def _upload_report_csv(self, remote_rel_path: str, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
        csv_bytes = self._format_csv_bytes(fieldnames, rows)
        try:
            self.sp.upload_bytes(remote_rel_path, csv_bytes, content_type="text/csv")
        except SharePointError as exc:
            # Keep a local fallback copy if SharePoint write permission is pending or transiently unavailable
            fallback = self.reports_fallback_dir / Path(remote_rel_path).name
            fallback.parent.mkdir(parents=True, exist_ok=True)
            fallback.write_bytes(csv_bytes)
            self._logger.warning("SharePoint report upload failed for %s (%s); cached locally at %s", remote_rel_path, exc, fallback)

    def _sync_reports(self, write_failure_report: bool = False) -> None:
        jobs = self.store.list_jobs(limit=5000)
        rows = [
            {
                "job_id": j["job_id"],
                "source_file": j["source_file"],
                "status": j["status"],
                "current_step": j["current_step"],
                "error_type": j["error_type"],
                "error_code": j["error_code"],
                "retry_count": j["retry_count"],
                "invoice_numbers": "; ".join(j["invoice_numbers"]),
                "renamed_file": j["renamed_file"] or "",
                "output_path": j["output_path"] or "",
                "epicoms_status": j["epicoms_status"],
                "epicoms_reference": j["epicoms_reference"] or "",
                "ocr_duration_ms": "" if j["ocr_duration_ms"] is None else j["ocr_duration_ms"],
                "rpa_duration_ms": "" if j["rpa_duration_ms"] is None else j["rpa_duration_ms"],
                "screenshot_path": j["screenshot_path"] or "",
                "manual_override": j["manual_override"],
                "error_message": j["error_message"],
                "updated_at": j["updated_at"],
            }
            for j in jobs
        ]
        with self._fs_lock:
            self._upload_report_csv(
                join_rel_path(self.reports_folder, "pipeline_report.csv"),
                PIPELINE_REPORT_FIELDS,
                rows,
            )
            if write_failure_report:
                failed = [r for r in rows if r["status"] == "FAIL"]
                if failed:
                    day_stamp = datetime.now().strftime("%Y%m%d")
                    self._upload_report_csv(
                        join_rel_path(self.reports_folder, f"failure_report_{day_stamp}.csv"),
                        PIPELINE_REPORT_FIELDS,
                        failed,
                    )
            self._update_monthly_report()

    def _update_monthly_report(self) -> None:
        ym = datetime.now().strftime("%Y-%m")
        stats = self.store.get_monthly_stats(ym)
        monthly_remote = join_rel_path(self.monthly_report_folder, "Monthly_Performance_Report.csv")
        existing: list[dict[str, str]] = []
        try:
            raw_csv = self.sp.download_bytes(monthly_remote).decode("utf-8-sig")
            existing = list(csv.DictReader(io.StringIO(raw_csv)))
        except SharePointNotFoundError:
            existing = []
        except SharePointError as exc:
            self._logger.warning("Could not read existing monthly report from SharePoint (%s); rebuilding current month row.", exc)

        updated_row = {
            "Month": ym,
            "Total runs": str(stats["total"]),
            "Successful": str(stats["successful"]),
            "Failed": str(stats["failed"]),
            "Hours saved": "TBD",
            "Remarks": f"Auto-updated from pipeline store ({utc_now()})",
        }
        replaced = False
        for i, row in enumerate(existing):
            if row.get("Month") == ym:
                existing[i] = updated_row
                replaced = True
                break
        if not replaced:
            existing.append(updated_row)

        self._upload_report_csv(monthly_remote, MONTHLY_FIELDS, existing)

    def get_status(self) -> dict[str, Any]:
        summary = self.store.get_summary_counts()
        return {
            "project_name": self.config.get("project_name"),
            "project_id": self.config.get("project_id"),
            "state": self.state,
            "storage_mode": "sharepoint_api",
            "sharepoint_site_url": self.sp.site_url,
            "sharepoint_base_folder": self.sp.base_folder,
            "watch_folder": self.sp.display_path(self.watch_folder),
            "archive_folder": self.sp.display_path(self.archive_folder),
            "success_folder": self.sp.display_path(self.success_folder),
            "fail_folder": self.sp.display_path(self.fail_folder),
            "output_folder": self.sp.display_path(self.reports_folder),
            "monthly_report_folder": self.sp.display_path(self.monthly_report_folder),
            "poll_interval_seconds": self.poll_interval,
            "workers": self.workers,
            "move_files": self.move_files,
            "epicoms_mode": self._epicoms_mode(),
            "rpa_session_active": bool(self._rpa_session and self._rpa_session.is_open),
            "ocr_queue_size": self._ocr_queue.qsize(),
            "rpa_queue_size": self._rpa_queue.qsize(),
            "queue_size": self._ocr_queue.qsize() + self._rpa_queue.qsize(),
            "active_jobs": summary["active_jobs"],
            "counts": {
                "total": summary["total"],
                "by_status": summary["by_status"],
                "by_step": summary["by_step"],
                "by_epicoms": summary["by_epicoms"],
                "manual_overrides": summary["manual_overrides"],
                "total_retries": summary["total_retries"],
            },
            "timestamp": utc_now(),
        }
