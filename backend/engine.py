import csv
import logging
import os
import queue
import shutil
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import requests

from backend.store import EventBus, PipelineStore, utc_now
from ocr import create_client, load_config, load_dotenv, parse_document, resolve_project_path
from pipeline import INVOICE_PROMPT, InvoiceExtraction, build_bl_filename, unique_dest_path

PIPELINE_REPORT_FIELDS = [
    "job_id",
    "source_file",
    "status",
    "current_step",
    "error_type",
    "invoice_numbers",
    "renamed_file",
    "output_path",
    "epicoms_status",
    "epicoms_reference",
    "manual_override",
    "error_message",
    "updated_at",
]


class PipelineEngine:
    """Orchestrates folder watching, Azure OCR, BL renaming, EpicOMS injection, and manual controls."""

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or load_config()
        paths = self.config.get("paths", {})
        pipe = self.config.get("pipeline", {})
        watcher = self.config.get("watcher", {})
        api_cfg = self.config.get("api", {})

        self.watch_dir = resolve_project_path(paths.get("input_dir", "../BL Scaning Document"))
        self.success_dir = resolve_project_path(paths.get("success_dir", "pipeline_output/success"))
        self.fail_dir = resolve_project_path(paths.get("fail_dir", "pipeline_output/fail"))
        self.logs_dir = resolve_project_path(paths.get("logs_dir", "Logs"))
        self.reports_dir = resolve_project_path(paths.get("reports_dir", "Reports"))
        self.db_path = resolve_project_path(api_cfg.get("db_path", "Logs/pipeline_state.db"))

        self.filename_prefix = str(pipe.get("filename_prefix", "BL-"))
        self.move_files = bool(pipe.get("move_files", False))
        self.workers = max(1, int(pipe.get("workers", 4)))
        self.poll_interval = float(watcher.get("poll_interval_seconds", 3))
        self.stability_wait = float(watcher.get("stability_wait_seconds", 0.5))
        self.default_scan_existing = bool(watcher.get("scan_existing_on_start", False))
        self.epicoms_cfg = self.config.get("epicoms", {})

        self.success_dir.mkdir(parents=True, exist_ok=True)
        self.fail_dir.mkdir(parents=True, exist_ok=True)
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self.reports_dir.mkdir(parents=True, exist_ok=True)

        self.store = PipelineStore(self.db_path)
        self.events = EventBus()
        self._logger = self._build_file_logger()

        self._state_lock = threading.RLock()
        self._fs_lock = threading.Lock()
        self._state = "IDLE"
        self._stop_event = threading.Event()
        self._pause_event = threading.Event()
        self._work_queue: queue.Queue[tuple[str, str]] = queue.Queue()
        self._seen_on_start: set[str] = set()
        self._watcher_thread: threading.Thread | None = None
        self._worker_threads: list[threading.Thread] = []
        self._client = None
        self._deployment: str | None = None

    def _build_file_logger(self) -> logging.Logger:
        stamp = datetime.now().strftime("%Y%m%d")
        log_file = self.logs_dir / f"backend_pipeline_{stamp}.log"
        logger = logging.getLogger(f"backend_pipeline_{id(self)}")
        logger.setLevel(logging.INFO)
        logger.propagate = False
        handler = logging.FileHandler(log_file, encoding="utf-8")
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
    def _fingerprint(path: Path) -> str:
        stat = path.stat()
        return f"{path.resolve()}|{stat.st_size}|{stat.st_mtime_ns}"

    def _is_file_stable(self, path: Path) -> bool:
        try:
            first_size = path.stat().st_size
            if first_size <= 0:
                return False
            if self.stability_wait > 0:
                time.sleep(self.stability_wait)
            return path.exists() and path.stat().st_size == first_size
        except OSError:
            return False

    # ---------- Pipeline Lifecycle Controls ----------

    def start(self, input_dir: str | None = None, scan_existing: bool | None = None) -> dict[str, Any]:
        with self._state_lock:
            if input_dir:
                target = resolve_project_path(input_dir)
                if not target.is_dir():
                    raise FileNotFoundError(f"Watch folder not found: {target}")
                self.watch_dir = target

            if self._state == "RUNNING":
                return self.get_status()
            if self._state == "PAUSED":
                return self.resume()

            if not self.watch_dir.is_dir():
                raise FileNotFoundError(f"Watch folder not found: {self.watch_dir}")

            should_scan = self.default_scan_existing if scan_existing is None else scan_existing
            self._seen_on_start.clear()
            if not should_scan:
                # Baseline existing PDFs so watcher only triggers on newly dropped files unless scan_existing=True
                for pdf in self.watch_dir.iterdir():
                    if pdf.is_file() and pdf.suffix.lower() == ".pdf":
                        try:
                            self._seen_on_start.add(self._fingerprint(pdf))
                        except OSError:
                            pass

            self._stop_event.clear()
            self._pause_event.set()
            self._state = "RUNNING"

            self._worker_threads = [
                threading.Thread(target=self._worker_loop, name=f"ocr-worker-{i+1}", daemon=True)
                for i in range(self.workers)
            ]
            for t in self._worker_threads:
                t.start()

            self._watcher_thread = threading.Thread(target=self._watcher_loop, name="folder-watcher", daemon=True)
            self._watcher_thread.start()

        self._emit(
            "pipeline_state",
            "PIPELINE_STARTED",
            f"Pipeline started watching {self.watch_dir} (scan_existing={should_scan}, workers={self.workers})",
            details={"watch_dir": str(self.watch_dir), "scan_existing": should_scan},
        )
        return self.get_status()

    def pause(self) -> dict[str, Any]:
        with self._state_lock:
            if self._state != "RUNNING":
                return self.get_status()
            self._pause_event.clear()
            self._state = "PAUSED"
        self._emit("pipeline_state", "PIPELINE_PAUSED", "Pipeline paused; in-flight steps will finish cleanly.")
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
            threads = ([self._watcher_thread] if self._watcher_thread else []) + list(self._worker_threads)

        for t in threads:
            if t and t.is_alive():
                t.join(timeout=5.0)

        with self._state_lock:
            self._watcher_thread = None
            self._worker_threads = []
            self._state = "IDLE"

        self._emit("pipeline_state", "PIPELINE_STOPPED", "Pipeline stopped.")
        return self.get_status()

    def shutdown(self) -> None:
        self.stop()
        self.store.close()
        for handler in list(self._logger.handlers):
            handler.close()
            self._logger.removeHandler(handler)

    # ---------- Folder Watching & Enqueueing ----------

    def scan_folder(self, include_existing: bool = True, max_files: int | None = None) -> list[dict[str, Any]]:
        if not self.watch_dir.is_dir():
            raise FileNotFoundError(f"Watch folder not found: {self.watch_dir}")

        pdfs = sorted(
            (p for p in self.watch_dir.iterdir() if p.is_file() and p.suffix.lower() == ".pdf"),
            key=lambda p: p.name.lower(),
        )
        detected: list[dict[str, Any]] = []
        for pdf in pdfs:
            if max_files is not None and len(detected) >= max_files:
                break
            try:
                fp = self._fingerprint(pdf)
            except OSError:
                continue
            if not include_existing and fp in self._seen_on_start:
                continue
            if self.store.has_fingerprint(fp):
                continue
            if not self._is_file_stable(pdf):
                continue
            job = self._enqueue_pdf(pdf, fp, trigger="folder_watcher" if not include_existing else "manual_scan")
            detected.append(job)
        return detected

    def enqueue_single_file(self, file_path: Path, force: bool = False) -> dict[str, Any]:
        if not file_path.is_file():
            raise FileNotFoundError(f"PDF not found: {file_path}")
        if file_path.suffix.lower() != ".pdf":
            raise ValueError(f"Only PDF files are supported, got '{file_path.suffix}'")

        fp = self._fingerprint(file_path)
        if force:
            fp = f"{fp}|manual|{time.time_ns()}"
        job = self._enqueue_pdf(file_path, fp, trigger="api_trigger")
        return job

    def _enqueue_pdf(self, pdf: Path, fingerprint: str, trigger: str) -> dict[str, Any]:
        job = self.store.create_job(source_file=pdf.name, source_path=str(pdf.resolve()), fingerprint=fingerprint)
        self._record_step(
            job["job_id"],
            step="FILE_DETECTED",
            step_status="completed",
            message=f"Detected PDF '{pdf.name}' in {pdf.parent}",
            job_updates={"status": "QUEUED"},
            metadata={"trigger": trigger, "source_path": str(pdf.resolve()), "size_bytes": pdf.stat().st_size},
        )
        self._dispatch(job["job_id"], start_from="OCR")
        return self.store.get_job(job["job_id"], include_steps=True)  # type: ignore[return-value]

    def _dispatch(self, job_id: str, start_from: str) -> None:
        if self.state in {"RUNNING", "PAUSED"}:
            self._work_queue.put((job_id, start_from))
        else:
            # Allow on-demand API file processing/retries even when folder watcher is IDLE
            threading.Thread(
                target=self._process_job,
                args=(job_id, start_from, False),
                daemon=True,
            ).start()

    def _watcher_loop(self) -> None:
        while not self._stop_event.is_set():
            if not self._pause_event.is_set():
                self._stop_event.wait(0.5)
                continue
            try:
                self.scan_folder(include_existing=False)
            except Exception as exc:
                self._emit("pipeline_error", "WATCHER_ERROR", f"Folder scan error: {exc}", level="ERROR")
            self._stop_event.wait(self.poll_interval)

    def _worker_loop(self) -> None:
        while not self._stop_event.is_set():
            if not self._pause_event.is_set():
                self._stop_event.wait(0.5)
                continue
            try:
                job_id, start_from = self._work_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                self._process_job(job_id, start_from, respect_pause=True)
            finally:
                self._work_queue.task_done()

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

    # ---------- Core Stage Execution ----------

    def _process_job(self, job_id: str, start_from: str = "OCR", respect_pause: bool = True) -> dict[str, Any]:
        job = self.store.get_job(job_id)
        if not job:
            raise KeyError(f"Job not found: {job_id}")

        if start_from == "OCR":
            if not self._wait_if_paused(job_id, respect_pause):
                return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]

            source_path = self._resolve_existing_pdf(job)
            self._record_step(
                job_id,
                step="OCR_STARTED",
                step_status="started",
                message=f"Starting Azure OpenAI OCR for '{job['source_file']}'",
                job_updates={"status": "RUNNING", "error_type": "", "error_message": ""},
            )
            self._record_step(
                job_id,
                step="OCR_RUNNING",
                step_status="running",
                message=f"OCR currently running for '{job['source_file']}'",
                metadata={"deployment": self.config.get("azure", {}).get("deployment")},
            )

            t0 = time.monotonic()
            try:
                client, deployment = self._get_azure_client()
                extracted = parse_document(source_path, InvoiceExtraction, INVOICE_PROMPT, client, deployment)
                duration_ms = int((time.monotonic() - t0) * 1000)
                invoices = extracted.invoice_numbers
                self._record_step(
                    job_id,
                    step="EXTRACTION_LOGGED",
                    step_status="completed",
                    message=f"Extracted invoice number(s): {invoices or 'NONE'} ({duration_ms} ms)",
                    job_updates={"invoice_numbers": invoices},
                    metadata={"invoice_numbers": invoices},
                    duration_ms=duration_ms,
                )
            except Exception as exc:
                duration_ms = int((time.monotonic() - t0) * 1000)
                self._record_step(
                    job_id,
                    step="EXTRACTION_LOGGED",
                    step_status="failed",
                    message=f"OCR failed: {exc}",
                    level="ERROR",
                    metadata={"error_type": "Technical"},
                    duration_ms=duration_ms,
                )
                self._route_to_fail(job_id, source_path, error_type="Technical", reason=str(exc))
                return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]

            # Validate extracted invoice number(s)
            new_name = build_bl_filename(invoices, prefix=self.filename_prefix, suffix=".pdf")
            if not new_name:
                self._route_to_fail(job_id, source_path, error_type="Data", reason="No invoice number found")
                return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]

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
                return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]
            ok = self._rename_to_success(job_id)
            if not ok:
                return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]
            start_from = "EPICOMS"

        if start_from == "EPICOMS":
            if not self._wait_if_paused(job_id, respect_pause):
                return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]
            self._inject_to_epicoms(job_id)

        self._sync_reports()
        return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]

    def _resolve_existing_pdf(self, job: dict[str, Any]) -> Path:
        candidates = [Path(job["source_path"])]
        if job.get("output_path"):
            candidates.append(Path(job["output_path"]))
        for p in candidates:
            if p.is_file():
                return p
        raise FileNotFoundError(f"PDF no longer found on disk for job {job['job_id']}: {job['source_path']}")

    def _route_to_fail(self, job_id: str, source_path: Path, error_type: str, reason: str) -> None:
        with self._fs_lock:
            dest = unique_dest_path(self.fail_dir, source_path.name)
            if source_path.resolve() != dest.resolve():
                transfer = shutil.move if self.move_files else shutil.copy2
                transfer(str(source_path), str(dest))

        self._record_step(
            job_id,
            step="VALIDATION_FAILED",
            step_status="failed",
            message=f"Routed to fail/ ({error_type}): {reason}",
            level="WARNING" if error_type == "Data" else "ERROR",
            job_updates={
                "status": "FAIL",
                "output_path": str(dest),
                "epicoms_status": "SKIPPED",
                "error_type": error_type,
                "error_message": reason,
            },
            metadata={"error_type": error_type, "fail_path": str(dest), "reason": reason},
        )
        self._sync_reports(write_failure_snapshot=True)

    def _rename_to_success(self, job_id: str) -> bool:
        job = self.store.get_job(job_id)
        if not job:
            return False
        invoices = job["invoice_numbers"]
        new_name = build_bl_filename(invoices, prefix=self.filename_prefix, suffix=".pdf")
        if not new_name:
            self._record_step(
                job_id,
                step="VALIDATION_FAILED",
                step_status="failed",
                message="Cannot rename: no valid invoice number after sanitization",
                level="WARNING",
                job_updates={"status": "FAIL", "error_type": "Data", "error_message": "Invalid invoice number"},
            )
            return False

        self._record_step(
            job_id,
            step="RENAMING",
            step_status="running",
            message=f"Renaming '{job['source_file']}' to '{new_name}'",
            job_updates={"status": "RUNNING"},
            metadata={"target_filename": new_name},
        )
        t0 = time.monotonic()
        try:
            source_path = self._resolve_existing_pdf(job)
            old_fail_copy = Path(job["output_path"]) if job.get("output_path") else None
            with self._fs_lock:
                dest = unique_dest_path(self.success_dir, new_name)
                is_from_fail = source_path.parent.resolve() == self.fail_dir.resolve()
                transfer = shutil.move if (self.move_files or is_from_fail) else shutil.copy2
                transfer(str(source_path), str(dest))
                # Clean up stale copy left in fail/ when rescuing via manual override in copy mode
                if (
                    old_fail_copy
                    and old_fail_copy.is_file()
                    and old_fail_copy.parent.resolve() == self.fail_dir.resolve()
                    and old_fail_copy.resolve() != dest.resolve()
                ):
                    old_fail_copy.unlink(missing_ok=True)
            duration_ms = int((time.monotonic() - t0) * 1000)
            self._record_step(
                job_id,
                step="RENAMED",
                step_status="completed",
                message=f"Renamed & saved to success/{dest.name}",
                job_updates={
                    "renamed_file": dest.name,
                    "output_path": str(dest),
                    "error_type": "",
                    "error_message": "",
                },
                metadata={"renamed_file": dest.name, "output_path": str(dest)},
                duration_ms=duration_ms,
            )
            return True
        except Exception as exc:
            duration_ms = int((time.monotonic() - t0) * 1000)
            self._record_step(
                job_id,
                step="RENAMING",
                step_status="failed",
                message=f"Rename failed: {exc}",
                level="ERROR",
                job_updates={"status": "FAIL", "error_type": "Technical", "error_message": str(exc)},
                duration_ms=duration_ms,
            )
            self._sync_reports(write_failure_snapshot=True)
            return False

    def _inject_to_epicoms(self, job_id: str) -> None:
        job = self.store.get_job(job_id)
        if not job or not job.get("output_path"):
            return
        file_path = Path(job["output_path"])
        mode = str(self.epicoms_cfg.get("mode", "mock")).lower()

        self._record_step(
            job_id,
            step="EPICOM_INJECTION_STARTED",
            step_status="running",
            message=f"Injecting '{file_path.name}' into EpicOMS (mode={mode})",
            job_updates={"status": "RUNNING", "epicoms_status": "INJECTING"},
            metadata={"mode": mode, "file": file_path.name, "invoice_numbers": job["invoice_numbers"]},
        )

        t0 = time.monotonic()
        try:
            if mode == "http":
                endpoint = str(self.epicoms_cfg.get("endpoint_url", "")).strip()
                if not endpoint:
                    raise ValueError("epicoms.endpoint_url is empty in Config/config.json")
                load_dotenv()
                api_key = os.environ.get(str(self.epicoms_cfg.get("api_key_env_var", "EPICOMS_API_KEY")))
                headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
                timeout = float(self.epicoms_cfg.get("timeout_seconds", 30))
                with file_path.open("rb") as fh:
                    resp = requests.post(
                        endpoint,
                        headers=headers,
                        files={"file": (file_path.name, fh, "application/pdf")},
                        data={
                            "invoice_number": "; ".join(job["invoice_numbers"]),
                            "bl_filename": file_path.name,
                            "source_file": job["source_file"],
                            "job_id": job_id,
                        },
                        timeout=timeout,
                    )
                resp.raise_for_status()
                body = resp.json() if "application/json" in resp.headers.get("content-type", "") else {}
                ref = str(body.get("reference_id") or body.get("id") or f"HTTP-{resp.status_code}")
            else:
                # shortcut: mock EpicOMS injector when epicoms.mode=='mock'; switch to mode='http' + endpoint_url + EPICOMS_API_KEY for live EpicOMS
                first_inv = job["invoice_numbers"][0] if job["invoice_numbers"] else "UNKNOWN"
                ref = f"MOCK-EPICOM-{first_inv}-{job_id[:6]}"

            duration_ms = int((time.monotonic() - t0) * 1000)
            self._record_step(
                job_id,
                step="EPICOM_INJECTED",
                step_status="completed",
                message=f"Injected '{file_path.name}' into EpicOMS (ref={ref}, mode={mode})",
                job_updates={
                    "status": "SUCCESS",
                    "epicoms_status": "INJECTED",
                    "epicoms_reference": ref,
                    "error_type": "",
                    "error_message": "",
                },
                metadata={"mode": mode, "epicoms_reference": ref},
                duration_ms=duration_ms,
            )
        except Exception as exc:
            duration_ms = int((time.monotonic() - t0) * 1000)
            self._record_step(
                job_id,
                step="EPICOM_FAILED",
                step_status="failed",
                message=f"EpicOMS injection failed: {exc}",
                level="ERROR",
                job_updates={
                    "status": "FAIL",
                    "epicoms_status": "FAILED",
                    "error_type": "Technical",
                    "error_message": str(exc),
                },
                metadata={"mode": mode, "error_type": "Technical"},
                duration_ms=duration_ms,
            )
            self._sync_reports(write_failure_snapshot=True)

    # ---------- Manual Intervention ----------

    def intervene(
        self,
        job_id: str,
        action: str,
        invoice_numbers: list[str] | None = None,
        note: str = "",
        proceed_to_epicoms: bool = True,
    ) -> dict[str, Any]:
        job = self.store.get_job(job_id)
        if not job:
            raise KeyError(f"Job not found: {job_id}")

        action_norm = action.strip().lower()
        if action_norm == "override_invoice":
            if not invoice_numbers or not build_bl_filename(invoice_numbers, prefix=self.filename_prefix):
                raise ValueError("override_invoice requires at least one valid invoice number.")
            self._record_step(
                job_id,
                step="MANUAL_INTERVENTION",
                step_status="manual",
                message=f"Manual invoice override -> {invoice_numbers}. {note}".strip(),
                job_updates={
                    "status": "RUNNING",
                    "invoice_numbers": invoice_numbers,
                    "manual_override": 1,
                    "error_type": "",
                    "error_message": "",
                },
                metadata={"action": action_norm, "invoice_numbers": invoice_numbers, "note": note},
            )
            if self._rename_to_success(job_id) and proceed_to_epicoms:
                self._inject_to_epicoms(job_id)
            elif not proceed_to_epicoms:
                self.store.update_job(job_id, status="SUCCESS", epicoms_status="SKIPPED")
            self._sync_reports()
            return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]

        if action_norm == "retry_ocr":
            self._record_step(
                job_id,
                step="MANUAL_INTERVENTION",
                step_status="manual",
                message=f"Manual retry OCR requested. {note}".strip(),
                job_updates={"status": "QUEUED", "error_type": "", "error_message": ""},
                metadata={"action": action_norm, "note": note},
            )
            self._dispatch(job_id, start_from="OCR")
            return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]

        if action_norm == "retry_epicoms":
            if not job.get("renamed_file") or not job.get("output_path") or not Path(job["output_path"]).is_file():
                raise ValueError("Cannot retry EpicOMS: renamed PDF does not exist in success/ yet.")
            self._record_step(
                job_id,
                step="MANUAL_INTERVENTION",
                step_status="manual",
                message=f"Manual retry EpicOMS injection requested. {note}".strip(),
                job_updates={"status": "RUNNING", "error_type": "", "error_message": ""},
                metadata={"action": action_norm, "note": note},
            )
            self._inject_to_epicoms(job_id)
            self._sync_reports()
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
            self._sync_reports(write_failure_snapshot=(target_status == "FAIL"))
            return self.store.get_job(job_id, include_steps=True)  # type: ignore[return-value]

        raise ValueError(f"Unsupported action '{action}'. Use override_invoice, retry_ocr, retry_epicoms, skip, or mark_failed.")

    # ---------- Reporting & Status ----------

    def _sync_reports(self, write_failure_snapshot: bool = False) -> None:
        jobs = self.store.list_jobs(limit=5000)
        rows = [
            {
                "job_id": j["job_id"],
                "source_file": j["source_file"],
                "status": j["status"],
                "current_step": j["current_step"],
                "error_type": j["error_type"],
                "invoice_numbers": "; ".join(j["invoice_numbers"]),
                "renamed_file": j["renamed_file"] or "",
                "output_path": j["output_path"] or "",
                "epicoms_status": j["epicoms_status"],
                "epicoms_reference": j["epicoms_reference"] or "",
                "manual_override": j["manual_override"],
                "error_message": j["error_message"],
                "updated_at": j["updated_at"],
            }
            for j in jobs
        ]
        with self._fs_lock:
            report_path = self.reports_dir / "pipeline_report.csv"
            with report_path.open("w", newline="", encoding="utf-8-sig") as f:
                writer = csv.DictWriter(f, fieldnames=PIPELINE_REPORT_FIELDS)
                writer.writeheader()
                writer.writerows(rows)

            if write_failure_snapshot:
                failed = [r for r in rows if r["status"] == "FAIL"]
                if failed:
                    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                    fail_report = self.reports_dir / f"failure_report_{stamp}.csv"
                    with fail_report.open("w", newline="", encoding="utf-8-sig") as f:
                        writer = csv.DictWriter(f, fieldnames=PIPELINE_REPORT_FIELDS)
                        writer.writeheader()
                        writer.writerows(failed)

    def get_status(self) -> dict[str, Any]:
        summary = self.store.get_summary_counts()
        return {
            "project_name": self.config.get("project_name"),
            "project_id": self.config.get("project_id"),
            "state": self.state,
            "watch_folder": str(self.watch_dir),
            "success_folder": str(self.success_dir),
            "fail_folder": str(self.fail_dir),
            "poll_interval_seconds": self.poll_interval,
            "workers": self.workers,
            "move_files": self.move_files,
            "epicoms_mode": self.epicoms_cfg.get("mode", "mock"),
            "queue_size": self._work_queue.qsize(),
            "active_jobs": summary["active_jobs"],
            "counts": {
                "total": summary["total"],
                "by_status": summary["by_status"],
                "by_step": summary["by_step"],
                "by_epicoms": summary["by_epicoms"],
                "manual_overrides": summary["manual_overrides"],
            },
            "timestamp": utc_now(),
        }
