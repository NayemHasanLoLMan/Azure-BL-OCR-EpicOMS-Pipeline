# Process Flow — Azure BL OCR & EpicOMS RPA Automation

**Project Name:** Azure BL OCR & Rename Automation  
**Project ID:** EPIC-RPA-BL-OCR-001  
**Version / Date:** v2.0 / 2026-12-24  

## 1. End-to-End Dual-Queue Process Flow

```mermaid
flowchart TD
    A["1. Shared Drive Folder Watcher Loop<br/>Non-blocking stability check + fingerprint dedupe"] --> B["FILE_DETECTED<br/>Persist job in SQLite + SSE push"]
    B --> C["2. Parallel OCR Queue (4 workers)<br/>OCR_STARTED -> OCR_RUNNING (Azure OpenAI gpt-6.3-astra)"]
    C --> D{"OCR succeeded?"}
    D -- "Transient Technical Error" --> R1["Auto-Retry OCR (exponential backoff)<br/>OCR_RETRYING up to ocr_max_attempts"]
    R1 -- "Retries Exhausted" --> F1["Route original PDF to fail/<br/>error_type=Technical + Daily Failure Report"]
    R1 -- "Retry" --> C
    D -- "OK" --> E["EXTRACTION_LOGGED<br/>Record po_numbers, invoice_numbers + ocr_duration_ms"]
    E --> F{"Valid PO number?"}
    F -- "No (Data Exception)" --> F2["No Blind Retry -> Route to fail/<br/>error_type=Data (Human in Loop)"]
    F -- "Yes" --> G["VALIDATION_SUCCESS -> RENAMING -> RENAMED<br/>Collision-safe BL-<PO number>.pdf in success/"]
    G --> H["3. Dedicated ERP RPA Queue (1 worker)<br/>Persistent Microsoft Edge session (ERPPortalSession)"]
    H --> I["RPA_LOGIN (reused across loop)<br/>OCSF Site=ALL -> preserve (S(...)) cookieless session"]
    I --> J{"Login OK?"}
    J -- "5102 Rejected (Auth)" --> CB["Auth Circuit Breaker:<br/>Auto-PAUSE Pipeline + Alert IT (0 retries)"]
    J -- "OK" --> K["RPA_NAVIGATE_SECTION -> WebFrmExportInvoiceregister -> Edit<br/>RPA_SEARCH_INVOICE (#MainContent_tbValue -> View)"]
    K --> L{"Invoice found & verified?"}
    L -- "Not Found / Mismatch (Data)" --> F3["Screenshot + No Blind Retry<br/>EPICOM_FAILED (error_type=Data)"]
    L -- "Matched" --> M["RPA_UPLOAD_BL<br/>Select row -> verify invoice -> attach Original BL* (#MainContent_FileUpload5) -> Save"]
    M --> N{"Upload OK?"}
    N -- "Transient Technical Error" --> R2["Reset Edge Session + Backoff<br/>RPA_RETRYING up to rpa_max_attempts"]
    R2 -- "Retry" --> H
    R2 -- "Retries Exhausted" --> F4["Screenshot + EPICOM_FAILED (Technical)"]
    N -- "OK" --> S["EPICOM_INJECTED (SUCCESS)<br/>Update Logs/ + Reports/ + Monthly Performance CSV"]
```

## 2. Optimization Summary (Looping, Retries, Error Handling, Reporting)

| Area | Production Design |
|---|---|
| **Folder Looping & Stability** | Watcher polls on `poll_interval_seconds` using a non-blocking multi-poll `(size, mtime_ns)` stability map so large batches dropped onto a shared drive never stall detection or read half-written PDFs. Crash recovery automatically resumes unfinished `QUEUED`/`RUNNING` SQLite jobs on restart. |
| **Dual-Queue Execution** | 4 parallel OCR workers run Azure OpenAI extraction + renaming concurrently without blocking on the browser; 1 dedicated RPA worker consumes renamed PDFs sequentially inside a single persistent Microsoft Edge session (`ERPPortalSession`), eliminating repeated logins and auto-closing Edge after `session_idle_close_seconds` of inactivity. |
| **Smart Retry Policy** | **Technical errors** (OCR 429/5xx/timeouts, transient RPA browser/network errors) auto-retry with exponential backoff (`backoff_base_seconds * 2^(attempt-1)`) and reset the Edge session before RPA retries. **Data exceptions** (no PO number for the filename, or invoice lookup failures such as `InvoiceNotFoundError` and `InvoiceMismatchError`) fail fast with **0 blind retries** for human-in-loop intervention. |
| **Auth Circuit Breaker** | `LoginRejectedError` (OCSF `5102`) triggers **0 retries** and automatically pauses the pipeline (`pause_on_auth_failure: true`) so expired/wrong credentials never lock out the ERP service account. |
| **Logging & Reporting** | Rotating file log (`Logs/backend_pipeline.log`, 5 MB x 10 backups), full SQLite step/log history (`Logs/pipeline_state.db`), live SSE stream (`/api/v1/pipeline/events`), full run ledger (`Reports/pipeline_report.csv`), daily consolidated failure report (`Reports/failure_report_YYYYMMDD.csv`), auto-updated `Reports/Monthly_Performance_Report.csv`, and automatic failure screenshots (`Logs/rpa_screenshots/`). |
