# Azure BL OCR & EpicOMS Pipeline

**Project ID:** `EPIC-RPA-BL-OCR-001`  
Follows the EPIC Group RPA Automation Governance Standard (`Automation_Governance_Standard.docx`).

## Project Folder Structure
- `Config/config.json` — Non-secret runtime config (Azure endpoint/deployment, paths, folder watcher interval, EpicOMS mode/endpoint, API host/port). Never store API keys here.
- `backend/` — FastAPI backend (`app.py`, `engine.py`, `store.py`) providing live step tracking, folder watcher, SSE stream, start/pause/resume/stop controls, EpicOMS injection, and manual intervention.
- `run_api.py` — Entrypoint to start the FastAPI server (`http://127.0.0.1:8000`, Swagger UI at `/docs`).
- `Logs/` — Timestamped per-run logs and SQLite state store (`pipeline_state.db`).
- `Reports/` — `pipeline_report.csv`, `failure_report_<timestamp>.csv`, `bl_results.csv`, `bl_results.json`, and `Monthly_Performance_Report.csv`.
- `Documentation/` — `BL_OCR_Automation_Governance.docx`, `Process_Flow.md`, `Data_and_Field_Mapping.md`, `Screenshots.md`, and `Azure_BL_OCR_Pipeline.postman_collection.json`.
- `pipeline_output/` — `success/` (renamed `BL-<invoice_number>.pdf`) and `fail/` (PDFs requiring manual intervention).
- `ocr.py` & `pipeline.py` — Shared Azure OpenAI parser and standalone batch CLIs.

## Setup
```powershell
python -m venv .venv
.\.venv\Scripts\pip install -r requirements.txt
Copy-Item .env.example .env  # local dev only; use Azure Key Vault in production
```

## Run FastAPI Backend (for Frontend & Postman)
```powershell
.\.venv\Scripts\python.exe run_api.py
# Open Swagger docs: http://127.0.0.1:8000/docs
# Import Postman collection: Documentation/Azure_BL_OCR_Pipeline.postman_collection.json
```

### Key API Endpoints
- `GET /api/v1/health`, `GET /api/v1/pipeline/stages`, `GET /api/v1/pipeline/status`, `GET /api/v1/pipeline/events` (SSE live stream)
- `POST /api/v1/pipeline/start`, `/pause`, `/resume`, `/stop`, `/scan`
- `GET /api/v1/jobs`, `GET /api/v1/jobs/{job_id}`, `POST /api/v1/jobs/process-file`, `POST /api/v1/jobs/upload`
- `POST /api/v1/jobs/{job_id}/intervene` (`override_invoice`, `retry_ocr`, `retry_epicoms`, `skip`, `mark_failed`)
- `GET /api/v1/logs`, `GET /api/v1/reports`, `GET /api/v1/reports/{filename}`

## Standalone Batch CLIs
```powershell
.\.venv\Scripts\python.exe pipeline.py
.\.venv\Scripts\python.exe ocr.py
```
