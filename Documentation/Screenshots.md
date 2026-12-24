# Screenshots & Execution Evidence — Azure BL OCR & EpicOMS RPA

**Project Name:** Azure BL OCR & Rename Automation  
**Project ID:** EPIC-RPA-BL-OCR-001  
**Version / Date:** v2.0 / 2026-12-24  

## 1. Screenshots Register (Section 4.3)

| Step No. | Screen / System | Screenshot / Evidence Location | Description / Fields Shown |
|---|---|---|---|
| 1 | Input Folder (`BL Scaning Document`) | Local source folder (`27` BL/AWB/FCR PDFs) | Source shipping PDFs monitored by the non-blocking watcher loop |
| 2 | Azure AI Foundry / OpenAI Portal | `[Pending capture - Azure Portal deployment screenshot]` | Configured via `AZURE_OPENAI_ENDPOINT`, deployment `gpt-6.3-astra` (mask API key) |
| 3 | EPICOMS OCSF Login & Export Invoice Register | `Logs/rpa_screenshots/dry_run_*.png` (`27` captured PNGs, gitignored) | Verified OCSF login (`Site: ALL`), `WebFrmExportInvoiceregister`, Edit search (`#MainContent_tbValue`), row select (`#MainContent_gvSearch`), loaded invoice match (`#MainContent_tbInvRegExportInvoiceNo`), and `Original BL*` (`#MainContent_FileUpload5`) with `BL-<invoice>.pdf` attached |
| 4 | Power Automate Unattended Flow & Machine Group | `[Pending capture - Power Automate portal screenshot]` | Production unattended flow trigger and service account connection |
| 5 | FastAPI Live Showcase, Run Logs & Reports | `Logs/backend_pipeline.log`, `Reports/pipeline_report.csv`, `Reports/Monthly_Performance_Report.csv` | Real-time step timeline, per-job `ocr_duration_ms` / `rpa_duration_ms`, retry counts, and audit CSVs |

## 2. Verified Full End-to-End Test Run Evidence (2026-12-24)

- **Scope:** All `27` real BL/AWB/FCR PDFs from `BL Scaning Document` (`epicoms.mode: "rpa"`, `dry_run: true`, `headless: true`)
- **Result:** **`27 / 27 SUCCESS`**, **`0 FAIL`**, **`0` retries**, total elapsed time **`67.2s`**
- **Session Reuse:** `RPA_LOGIN` executed **`1` time** (`7.6s` initial login + first invoice), then reused the live Microsoft Edge cookieless `(S(...))` session across all remaining `26` invoices at **~1.7s per invoice** (`1579 ms` – `2125 ms`)
- **Evidence Artifacts:** `27` renamed PDFs in `pipeline_output/success/`, `27` full-page confirmation screenshots in `Logs/rpa_screenshots/`, `Reports/pipeline_report.csv`, `Reports/Monthly_Performance_Report.csv`, and `Logs/backend_pipeline.log`.
