# Azure BL OCR & EpicOMS RPA Pipeline

**Project ID:** `EPIC-RPA-BL-OCR-001`  
Production-ready automation following the EPIC Group RPA Governance Standard: continuously watches the SharePoint `Input/` folder via **Microsoft Graph API** (no local OneDrive sync needed), extracts the commercial invoice number via Azure OpenAI (`gpt-6.3-astra`), renames each PDF to `BL-<invoice_number>.pdf` in SharePoint `Success/` (archiving originals in `Archive/`), uploads and saves it in **EPICOMS OCSF** (`WebFrmExportInvoiceregister` → `Original BL*`), and exposes live step tracking + manual intervention over FastAPI & SSE.

## Project Structure

| Path | Purpose |
|---|---|
| `Config/config.json` | Non-secret config: SharePoint base & relative folders, Azure deployment, dual-queue worker & retry settings, OCSF RPA selectors, `on_existing_bl` policy, API host/port. Never store credentials here. |
| `backend/sharepoint.py` | Thread-safe Microsoft Graph SharePoint API client (Entra ID client credentials, token refresh, 429/5xx retries, pagination, >4 MB chunked upload sessions, atomic move/rename, health checks). |
| `backend/app.py` | FastAPI REST + SSE backend (`/api/v1/*`, Swagger UI at `/docs`). |
| `backend/engine.py` | Dual-queue engine: non-blocking SharePoint folder watcher, 4 parallel OCR workers, 1 dedicated RPA worker, Technical/Data retries, auth circuit breaker, crash recovery, rotating logs, SharePoint CSV/monthly reports. |
| `backend/erp_rpa.py` | Playwright Microsoft Edge RPA (`ERPPortalSession`) for live OCSF login, cookieless `(S(...))` session navigation, Edit search, row selection, invoice match guard, existing-BL guard, `Original BL*` upload, and Save. |
| `backend/store.py` | Local SQLite persistence (`Logs/pipeline_state.db` in WAL mode) for jobs, step timelines, retries, durations, and extraction logs + thread-safe SSE `EventBus`. |
| `scripts/` | Windows background runner & auto-startup scripts (`start_background.ps1`, `stop_background.ps1`, `status_background.ps1`, `install_startup.ps1`). |
| `ocr.py` & `pipeline.py` | Shared Azure OpenAI parser, PDF validation, filename sanitization, and standalone batch CLIs. |
| `run_api.py` | Starts the FastAPI backend (`http://127.0.0.1:8000`) and auto-starts the continuous `Input\` folder watcher (`watcher.auto_start: true`). |
| `Documentation/` | `Automation_Governance_Standard.docx`, `BL_OCR_Automation_Governance.docx`, `Process_Flow.md`, `Data_and_Field_Mapping.md`, `Screenshots.md`, and `Azure_BL_OCR_Pipeline.postman_collection.json`. |

## SharePoint Folder Layout (`SHAREPOINT_BASE_FOLDER` via Graph API)
- `Input/` — Drop incoming BL PDFs here to trigger processing.
- `Archive/` — Original incoming PDFs moved here only after the full process (OCR + rename + OCSF upload) succeeds.
- `Success/` — Renamed `BL-<invoice_number>.pdf` files that completed OCR, renaming, and OCSF ERP upload/save.
- `Fail/` — PDFs that failed at any stage (download, OCR, missing invoice, rename, or ERP upload) for manual intervention/retry.
- `Output/` — Live `pipeline_report.csv` and daily `failure_report_YYYYMMDD.csv`.
- `MonthlyReport/` — Auto-updated `Monthly_Performance_Report.csv`.
- `Logs/` — Synced `backend_pipeline.log`, `pipeline_logs.csv`, `failure_logs_YYYYMMDD.csv`, and `Logs/rpa_screenshots/` evidence PNGs (SQLite `Logs/pipeline_state.db` stays local).

## Setup
```powershell
python -m venv .venv
.\.venv\Scripts\pip install -r requirements.txt
Copy-Item .env.example .env
# Fill in AZURE_OPENAI_*, ERP_*, and SHAREPOINT_TENANT_ID / CLIENT_ID / CLIENT_SECRET / SITE_URL / BASE_FOLDER
```
*(Ensure the Entra App Registration has **`Sites.Selected`** with **`write`** permission granted on the target SharePoint site.)*

## Running the Service

### 1. Background Service & Windows Startup
```powershell
# Register auto-start on Windows login (no admin needed)
.\scripts\install_startup.ps1
# Remove from Windows startup:
.\scripts\install_startup.ps1 -Uninstall

# Start / check / stop the hidden background service
.\scripts\start_background.ps1
.\scripts\status_background.ps1
.\scripts\stop_background.ps1
```

### 2. Foreground Server (Dev & Swagger UI)
```powershell
.\.venv\Scripts\python.exe run_api.py
# Swagger UI: http://127.0.0.1:8000/docs
# Postman:    Import Documentation/Azure_BL_OCR_Pipeline.postman_collection.json
```

### 3. Standalone Single-Invoice ERP Upload CLI
```powershell
.\.venv\Scripts\python.exe -m backend.erp_rpa --invoice C4637LV26PA0603 --headed
```
