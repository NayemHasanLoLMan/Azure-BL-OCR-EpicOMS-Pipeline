import asyncio
import json
import re
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, File, HTTPException, Query, Request, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response, StreamingResponse
from pydantic import BaseModel, Field

from backend.engine import PipelineEngine
from backend.sharepoint import (
    SharePointAuthError,
    SharePointError,
    SharePointNotFoundError,
    SharePointPermissionError,
    join_rel_path,
)
from ocr import load_config

PIPELINE_STAGES = [
    {"key": "FILE_DETECTED", "order": 1, "label": "File Detected", "description": "New PDF detected in SharePoint Input/ folder."},
    {"key": "OCR_STARTED", "order": 2, "label": "OCR Started", "description": "OCR job picked up by worker."},
    {"key": "OCR_RUNNING", "order": 3, "label": "OCR Running", "description": "Azure OpenAI extracting PO and commercial invoice numbers."},
    {"key": "OCR_RETRYING", "order": 3, "label": "OCR Retrying", "description": "Auto-retrying Azure OCR after a transient Technical error."},
    {"key": "EXTRACTION_LOGGED", "order": 4, "label": "Extraction Logged", "description": "OCR output and timing recorded in extraction log."},
    {"key": "VALIDATION_SUCCESS", "order": 5, "label": "Validation Passed", "description": "At least one PO number extracted for the filename."},
    {"key": "VALIDATION_FAILED", "order": 5, "label": "Validation Failed", "description": "OCR failed or no PO number found; routed to fail/."},
    {"key": "RENAMING", "order": 6, "label": "Renaming File", "description": "Renaming PDF to BL-<PO_number>.pdf."},
    {"key": "RENAMED", "order": 7, "label": "File Renamed", "description": "Renamed BL-<invoice>.pdf staged for EpicOMS upload (moved to Success/ after full completion)."},
    {"key": "EPICOM_INJECTION_STARTED", "order": 8, "label": "EpicOMS Injecting", "description": "Uploading renamed BL PDF and invoice metadata to EpicOMS."},
    {"key": "RPA_LOGIN", "order": 8, "label": "ERP Portal Login", "description": "RPA bot signing into the ERP portal using service account credentials."},
    {"key": "RPA_NAVIGATE_SECTION", "order": 8, "label": "Navigate ERP Section", "description": "RPA bot opening the BL upload section in the ERP portal."},
    {"key": "RPA_SEARCH_INVOICE", "order": 8, "label": "Search Invoice", "description": "RPA bot searching the ERP portal for the extracted invoice number."},
    {"key": "RPA_UPLOAD_BL", "order": 8, "label": "Upload BL PDF", "description": "RPA bot attaching the renamed BL PDF to Original BL*."},
    {"key": "RPA_SAVE_BL", "order": 8, "label": "Save BL in ERP", "description": "RPA bot clicking Save and verifying ERP confirmation."},
    {"key": "RPA_RETRYING", "order": 8, "label": "ERP RPA Retrying", "description": "Auto-retrying ERP upload after resetting browser session on transient Technical error."},
    {"key": "EPICOM_INJECTED", "order": 9, "label": "EpicOMS Injected", "description": "Full process succeeded: saved in EpicOMS, finalized in SharePoint Success/, and original archived."},
    {"key": "EPICOM_SKIPPED", "order": 9, "label": "EpicOMS Skipped", "description": "Skipped upload because Original BL was already uploaded on ERP; routed out of Input/."},
    {"key": "EPICOM_FAILED", "order": 9, "label": "EpicOMS Failed", "description": "EpicOMS injection failed; PDF routed to SharePoint Fail/ with failure logs and screenshot."},
    {"key": "MANUAL_INTERVENTION", "order": 10, "label": "Manual Intervention", "description": "Operator overrode invoice, retried a step, or skipped job."},
]

SAFE_UPLOAD_RE = re.compile(r'[^A-Za-z0-9._ -]+')


class StartPipelineRequest(BaseModel):
    input_dir: str | None = Field(default=None, description="Optional override for watched SharePoint relative folder path.")
    scan_existing: bool | None = Field(
        default=None,
        description="If true, also enqueue PDFs already sitting in the watch folder. Defaults to Config/config.json.",
    )


class ScanFolderRequest(BaseModel):
    include_existing: bool = Field(default=True, description="Include PDFs already present before pipeline started.")
    max_files: int | None = Field(default=None, ge=1, le=500, description="Optional limit on number of files to enqueue.")


class ProcessFileRequest(BaseModel):
    file_path: str = Field(..., description="SharePoint relative path (e.g. 'Input/doc.pdf' or 'doc.pdf').")
    force: bool = Field(default=True, description="Process even if this exact file fingerprint was processed earlier.")


class InterveneRequest(BaseModel):
    action: Literal["override_po", "override_invoice", "retry_ocr", "retry_epicoms", "skip", "mark_failed"]
    po_numbers: list[str] | None = Field(default=None, description="Required when action='override_po'.")
    invoice_numbers: list[str] | None = Field(
        default=None,
        description="Required when action='override_invoice', e.g. ['E10210US26-4094'].",
    )
    note: str = Field(default="", description="Operator reason recorded in audit log.")
    proceed_to_epicoms: bool = Field(
        default=True,
        description="When action='override_invoice', immediately inject renamed PDF into EpicOMS.",
    )
    force_overwrite: bool = Field(
        default=False,
        description="When true, allows overwriting an existing Original BL already uploaded on the ERP invoice.",
    )


def create_app(engine: PipelineEngine | None = None) -> FastAPI:
    cfg = load_config()
    cors_origins = cfg.get("api", {}).get("cors_origins", ["*"])

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        eng = engine or PipelineEngine(cfg)
        app.state.engine = eng
        if cfg.get("watcher", {}).get("auto_start", False) and eng.state == "IDLE":
            try:
                eng.start()
            except Exception as exc:
                eng._emit("pipeline_error", "AUTO_START_FAILED", f"Auto-start skipped: {exc}", level="ERROR")
        yield
        eng.shutdown()

    app = FastAPI(
        title="Azure BL OCR & EpicOMS Pipeline API",
        version="1.0.0",
        description=(
            "Backend API for real-time visualization and control of the BL PDF OCR, "
            "PO and invoice extraction, PO based renaming, EpicOMS injection, "
            "and human-in-the-loop manual intervention pipeline."
        ),
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=cors_origins,
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    def get_engine(request: Request) -> PipelineEngine:
        return request.app.state.engine

    # ---------- Health & Stages ----------

    @app.get("/api/v1/health", tags=["Health & Status"])
    def health(request: Request) -> dict[str, Any]:
        eng = get_engine(request)
        sp_health = eng.check_sharepoint_health()
        return {
            "status": "ok",
            "project_name": eng.config.get("project_name"),
            "project_id": eng.config.get("project_id"),
            "pipeline_state": eng.state,
            "storage_mode": "sharepoint_api",
            "azure_deployment": eng.config.get("azure", {}).get("deployment"),
            "epicoms_mode": eng.epicoms_cfg.get("mode", "rpa"),
            "sharepoint_connected": bool(sp_health.get("connected")),
            "sharepoint_site_url": sp_health.get("site_url"),
            "watch_folder_exists": bool(sp_health.get("connected")),
            "sharepoint_error": sp_health.get("error"),
        }

    @app.get("/api/v1/pipeline/stages", tags=["Health & Status"])
    def list_stages() -> dict[str, Any]:
        return {"stages": PIPELINE_STAGES}

    @app.get("/api/v1/pipeline/status", tags=["Health & Status"])
    def pipeline_status(request: Request) -> dict[str, Any]:
        return get_engine(request).get_status()

    # ---------- Live SSE Stream ----------

    @app.get("/api/v1/pipeline/events", tags=["Health & Status"])
    async def pipeline_events(request: Request) -> StreamingResponse:
        eng = get_engine(request)
        loop = asyncio.get_running_loop()
        q = eng.events.subscribe(loop)

        async def event_generator():
            try:
                snapshot = {"event": "snapshot", "data": eng.get_status()}
                yield f"event: snapshot\ndata: {json.dumps(snapshot['data'])}\n\n"
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        evt = await asyncio.wait_for(q.get(), timeout=15.0)
                        evt_name = evt.get("event", "message")
                        yield f"event: {evt_name}\ndata: {json.dumps(evt)}\n\n"
                    except asyncio.TimeoutError:
                        yield ": heartbeat\n\n"
            finally:
                eng.events.unsubscribe(q)

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
        )

    # ---------- Pipeline Controls (Start / Pause / Resume / Stop / Scan) ----------

    @app.post("/api/v1/pipeline/start", tags=["Pipeline Controls"])
    def start_pipeline(request: Request, body: StartPipelineRequest | None = None) -> dict[str, Any]:
        eng = get_engine(request)
        payload = body or StartPipelineRequest()
        try:
            return eng.start(input_dir=payload.input_dir, scan_existing=payload.scan_existing)
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except SharePointPermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except SharePointAuthError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        except SharePointError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.post("/api/v1/pipeline/pause", tags=["Pipeline Controls"])
    def pause_pipeline(request: Request) -> dict[str, Any]:
        return get_engine(request).pause()

    @app.post("/api/v1/pipeline/resume", tags=["Pipeline Controls"])
    def resume_pipeline(request: Request) -> dict[str, Any]:
        return get_engine(request).resume()

    @app.post("/api/v1/pipeline/stop", tags=["Pipeline Controls"])
    def stop_pipeline(request: Request) -> dict[str, Any]:
        return get_engine(request).stop()

    @app.post("/api/v1/pipeline/scan", tags=["Pipeline Controls"])
    def trigger_scan(request: Request, body: ScanFolderRequest | None = None) -> dict[str, Any]:
        eng = get_engine(request)
        payload = body or ScanFolderRequest()
        try:
            detected = eng.scan_folder(include_existing=payload.include_existing, max_files=payload.max_files)
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except SharePointPermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except SharePointError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        return {"detected_count": len(detected), "jobs": detected}

    # ---------- Jobs & Step Tracking ----------

    @app.get("/api/v1/jobs", tags=["Jobs & Step Tracking"])
    def list_jobs(
        request: Request,
        status: str | None = Query(default=None, description="Filter by status: QUEUED, RUNNING, PAUSED, SUCCESS, FAIL, SKIPPED"),
        step: str | None = Query(default=None, description="Filter by current_step, e.g. OCR_RUNNING, EPICOM_INJECTED"),
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        eng = get_engine(request)
        items = eng.store.list_jobs(status=status, step=step, limit=limit, offset=offset)
        return {"count": len(items), "jobs": items}

    @app.get("/api/v1/jobs/{job_id}", tags=["Jobs & Step Tracking"])
    def get_job(request: Request, job_id: str) -> dict[str, Any]:
        job = get_engine(request).store.get_job(job_id, include_steps=True)
        if not job:
            raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found.")
        return job

    @app.post("/api/v1/jobs/process-file", status_code=202, tags=["Jobs & Step Tracking"])
    def process_file(request: Request, body: ProcessFileRequest) -> dict[str, Any]:
        eng = get_engine(request)
        try:
            return eng.enqueue_single_file(body.file_path, force=body.force)
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except SharePointPermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except SharePointError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.post("/api/v1/jobs/upload", status_code=202, tags=["Jobs & Step Tracking"])
    async def upload_pdf(request: Request, file: UploadFile = File(...)) -> dict[str, Any]:
        eng = get_engine(request)
        raw_name = Path(file.filename or "").name
        safe_name = SAFE_UPLOAD_RE.sub("_", raw_name).strip(" .")
        if not safe_name or Path(safe_name).suffix.lower() != ".pdf":
            raise HTTPException(status_code=400, detail="Only .pdf files can be uploaded.")

        content = await file.read()
        if not content:
            raise HTTPException(status_code=400, detail="Uploaded PDF is empty.")

        try:
            return eng.upload_and_enqueue_pdf(safe_name, content)
        except SharePointPermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except SharePointError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    # ---------- Manual Intervention ----------

    @app.post("/api/v1/jobs/{job_id}/intervene", tags=["Manual Intervention"])
    def intervene_job(request: Request, job_id: str, body: InterveneRequest) -> dict[str, Any]:
        eng = get_engine(request)
        try:
            return eng.intervene(
                job_id=job_id,
                action=body.action,
                invoice_numbers=body.invoice_numbers,
                po_numbers=body.po_numbers,
                note=body.note,
                proceed_to_epicoms=body.proceed_to_epicoms,
                force_overwrite=body.force_overwrite,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    # ---------- Extraction Logs & Reports ----------

    @app.get("/api/v1/logs", tags=["Logs & Reports"])
    def get_logs(
        request: Request,
        job_id: str | None = Query(default=None),
        level: str | None = Query(default=None, description="INFO, WARNING, or ERROR"),
        step: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
    ) -> dict[str, Any]:
        logs = get_engine(request).store.list_logs(job_id=job_id, level=level, step=step, limit=limit)
        return {"count": len(logs), "logs": logs}

    @app.get("/api/v1/reports", tags=["Logs & Reports"])
    def list_reports(request: Request) -> dict[str, Any]:
        eng = get_engine(request)
        reports: list[dict[str, Any]] = []
        for folder in (eng.reports_folder, eng.monthly_report_folder):
            try:
                items = eng.sp.list_files(folder, exts={".csv", ".json"})
            except SharePointNotFoundError:
                continue
            except SharePointError as exc:
                raise HTTPException(status_code=502, detail=str(exc)) from exc
            for item in items:
                reports.append(
                    {
                        "filename": item["name"],
                        "folder": folder,
                        "size_bytes": item["size"],
                        "last_modified": item["lastModifiedDateTime"],
                        "download_url": f"/api/v1/reports/{item['name']}",
                    }
                )
        reports.sort(key=lambda r: r.get("last_modified") or "", reverse=True)
        return {
            "output_dir": eng.sp.display_path(eng.reports_folder),
            "monthly_report_dir": eng.sp.display_path(eng.monthly_report_folder),
            "reports": reports,
        }

    @app.get("/api/v1/reports/{filename}", tags=["Logs & Reports"])
    def download_report(request: Request, filename: str) -> Response:
        if Path(filename).name != filename or Path(filename).suffix.lower() not in {".csv", ".json"}:
            raise HTTPException(status_code=400, detail="Invalid report filename.")
        eng = get_engine(request)
        media_type = "application/json" if filename.lower().endswith(".json") else "text/csv; charset=utf-8"
        for folder in (eng.reports_folder, eng.monthly_report_folder):
            remote_path = join_rel_path(folder, filename)
            try:
                data = eng.sp.download_bytes(remote_path)
                return Response(
                    content=data,
                    media_type=media_type,
                    headers={"Content-Disposition": f'attachment; filename="{filename}"'},
                )
            except SharePointNotFoundError:
                continue
            except SharePointError as exc:
                raise HTTPException(status_code=502, detail=str(exc)) from exc
        raise HTTPException(status_code=404, detail=f"Report '{filename}' not found in SharePoint.")

    return app


app = create_app()
