# Azure BL OCR & EpicOMS RPA Pipeline

**Project ID:** `EPIC-RPA-BL-OCR-001`  
End-to-end automation following the EPIC Group RPA Governance Standard: watches a shared drive folder for incoming Bill of Lading (BL) / AWB / FCR PDFs, extracts the commercial invoice number via Azure OpenAI (`gpt-6.3-astra`), renames each PDF to `BL-<invoice_number>.pdf`, and uploads it to **EPICOMS OCSF** (`WebFrmExportInvoiceregister` → `Original BL*`) using a persistent Microsoft Edge Playwright RPA session, with a FastAPI + SSE backend for live visualization and manual intervention.

## Project Structure

| Path | Purpose |
|---|---|
| `Config/config.json` | Non-secret config: paths, Azure deployment, dual-queue worker & retry settings, OCSF RPA selectors, `dry_run` safety toggle, API host/port. Never store credentials here. |
| `backend/app.py` | FastAPI REST + SSE backend (`/api/v1/*`, Swagger UI at `/docs`). |
| `backend/engine.py` | Dual-queue engine: non-blocking folder watcher, 4 parallel OCR workers, 1 dedicated RPA worker, smart Technical vs Data retries, auth circuit breaker, crash recovery, rotating logs, CSV/monthly reports. |
| `backend/erp_rpa.py` | Playwright Microsoft Edge RPA (`ERPPortalSession`) for OCSF login, cookieless `(S(...))` session navigation, Edit search, row selection, invoice verification, and `Original BL*` upload + CLI. |
| `backend/store.py` | SQLite persistence (`Logs/pipeline_state.db` in WAL mode) for jobs, step timelines, retries, durations, and extraction logs + thread-safe SSE `EventBus`. |
| `ocr.py` & `pipeline.py` | Shared Azure OpenAI parser, filename sanitization, and standalone batch CLIs. |
| `run_api.py` | Starts the FastAPI backend server (`http://127.0.0.1:8000`) and auto-starts the continuous folder watcher (`watcher.auto_start: true`). |
| `scripts/` | Windows background runner & auto-startup scripts (`start_background.ps1`, `stop_background.ps1`, `status_background.ps1`, `install_startup.ps1`). |
| `Logs/` | Rotating `backend_pipeline.log`, `pipeline_state.db`, and `rpa_screenshots/` (gitignored). |
| `Reports/` | `pipeline_report.csv`, daily `failure_report_YYYYMMDD.csv`, `bl_results.*`, and auto-updated `Monthly_Performance_Report.csv`. |
| `Documentation/` | `BL_OCR_Automation_Governance.docx`, `Process_Flow.md`, `Data_and_Field_Mapping.md`, `Screenshots.md`, and `Azure_BL_OCR_Pipeline.postman_collection.json`. |

## Setup
```powershell
python -m venv .venv
.\.venv\Scripts\pip install -r requirements.txt
Copy-Item .env.example .env
# Fill in AZURE_OPENAI_ENDPOINT, AZURE_OPENAI_API_KEY, ERP_PORTAL_URL, ERP_USERNAME, ERP_PASSWORD
# (Use Azure Key Vault in production; .env is gitignored)
```

## Running the Project

### 1. Background Service & Windows Startup (Continuous Folder Watching)
```powershell
# Register auto-start on Windows login (Scheduled Task, with Startup-folder fallback; no admin needed)
.\scripts\install_startup.ps1
# Remove from Windows startup:
.\scripts\install_startup.ps1 -Uninstall

# Start / check / stop the hidden background service anytime
.\scripts\start_background.ps1
.\scripts\status_background.ps1
.\scripts\stop_background.ps1
```

### 2. FastAPI Backend Foreground (Dev & Swagger UI)
```powershell
.\.venv\Scripts\python.exe run_api.py
# Swagger UI: http://127.0.0.1:8000/docs
# Postman:    Import Documentation/Azure_BL_OCR_Pipeline.postman_collection.json
```
Key endpoints:
- **Live Status & Stream:** `GET /api/v1/health`, `/api/v1/pipeline/stages`, `/api/v1/pipeline/status`, `/api/v1/pipeline/events` (SSE)
- **Controls:** `POST /api/v1/pipeline/start`, `/pause`, `/resume`, `/stop`, `/scan`
- **Jobs & Upload:** `GET /api/v1/jobs`, `/api/v1/jobs/{job_id}`, `POST /api/v1/jobs/process-file`, `/api/v1/jobs/upload`
- **Manual Intervention:** `POST /api/v1/jobs/{job_id}/intervene` (`override_invoice`, `retry_ocr`, `retry_epicoms`, `skip`, `mark_failed`)
- **Logs & Reports:** `GET /api/v1/logs`, `/api/v1/reports`, `/api/v1/reports/{filename}`

### 2. ERP Portal RPA CLI (Step-by-Step Verification)
```powershell
# Verify login + Export Invoice Register -> Edit in visible Edge
.\.venv\Scripts\python.exe -m backend.erp_rpa --open-edit --headed

# Dry-run: search invoice, select row, attach BL-<invoice>.pdf in Original BL*, keep Edge open (no Save)
.\.venv\Scripts\python.exe -m backend.erp_rpa --invoice C4637LV26PA0603 --dry-run --headed --keep-open

# Live save for a single invoice
.\.venv\Scripts\python.exe -m backend.erp_rpa --invoice C4637LV26PA0603 --save --headed --capture-success
```

### 3. Standalone Batch CLIs
```powershell
.\.venv\Scripts\python.exe pipeline.py   # OCR invoice + rename into pipeline_output/success|fail
.\.venv\Scripts\python.exe ocr.py        # Full 25-field BL/AWB/FCR extraction to Reports/bl_results.*
```

## Production Go-Live Checklist
1. Verify one live `--save --headed --keep-open` run on a test invoice and set the exact `success_indicator` selector in `Config/config.json`.
2. Flip `epicoms.rpa.dry_run` from `true` to `false` and keep `epicoms.rpa.headless: true`.
3. Move secrets from local `.env` to Azure Key Vault / RPA service account environment variables.
4. Restrict `api.cors_origins` in `Config/config.json` from `["*"]` to your frontend origin and place API auth in front of FastAPI.
