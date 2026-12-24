# Process Flow — Azure BL OCR & Rename Automation

**Project Name:** Azure BL OCR & Rename Automation  
**Project ID:** EPIC-RPA-BL-OCR-001  
**Version / Date:** v1.0 / 2026-12-23  

## 1. End-to-End Process Flow Diagram

```mermaid
flowchart TD
    A["1. Start Trigger<br/>(Scheduled Power Automate Unattended Flow / CLI)"] --> B["2. Load Config & Credentials<br/>Config/config.json + Secure Store (.env / Key Vault)"]
    B --> C["3. Scan Input Folder<br/>Collect *.pdf from BL Scaning Document"]
    C --> D{"PDFs found?"}
    D -- No --> E["Log Technical Error & Alert Support"]
    D -- Yes --> F["4. Base64-Encode PDF & Call Azure OpenAI<br/>gpt-6.3-astra (max_retries=3, workers=4)"]
    F --> G{"API / OCR succeeded?"}
    G -- No (Technical Error) --> H["Copy/Move original PDF to fail/<br/>Record Technical Failure"]
    G -- Yes --> I["5. Validate & Sanitize Extracted Invoice No.<br/>Strip invalid chars, dedupe, build BL-<invoice>.pdf"]
    I --> J{"Valid invoice no. found?"}
    J -- No (Data Exception) --> K["Copy/Move original PDF to fail/<br/>Record Data Exception"]
    J -- Yes --> L["6. Collision Check & Route to success/<br/>Rename BL-<invoice>.pdf (or suffix (2) if duplicate)"]
    H --> M["7. Write Run Log (Logs/) & Reports (Reports/)<br/>pipeline_report.csv + failure_report_*.csv if failed"]
    K --> M
    L --> M
    M --> N{"Any failures?"}
    N -- Yes --> O["8a. Send Failure Alert + Failure Report<br/>to Business Owner (Data) / Support (Technical)"]
    N -- No --> P["8b. Send Run Completed Notification"]
```

## 2. Step-by-Step Process Table (Section 4.1)

| Step No. | Process Step | Input | Output | Decision / Human Touchpoint |
|---|---|---|---|---|
| 1 | Load config & initialize run logger | `Config/config.json`, `AZURE_OPENAI_API_KEY` (Key Vault in prod / `.env` local) | Runtime settings, Azure OpenAI client, `Logs/pipeline_<timestamp>.log` | Auto; fails fast with Technical error if endpoint/key invalid |
| 2 | Scan input folder | Source folder (`..\BL Scaning Document`) | Sorted list of `.pdf` files | Auto; ignores non-PDF files; exits with error if folder missing or empty |
| 3 | OCR PDF via Azure OpenAI | Each `.pdf` (base64 `input_file`) + `INVOICE_PROMPT` | Structured `InvoiceExtraction.invoice_numbers` list | Auto retries up to 3x on transient API errors (429/5xx) |
| 4 | Validate & sanitize invoice number | Extracted `invoice_numbers` | Sanitized target filename `BL-<invoice_number>.pdf` or `None` | Decision: valid invoice -> `success/`; empty/missing -> `fail/` (Human in loop reviews `fail/`) |
| 5 | Route & rename PDF | Source PDF + target folder (`success/` or `fail/`) | Renamed PDF in `pipeline_output/success/` or original PDF in `pipeline_output/fail/` | Auto collision guard (` (2)`, ` (3)`) prevents overwriting existing files |
| 6 | Generate reports & notifications | Per-file outcomes (`status`, `error_type`, `reason`) | `Reports/pipeline_report.csv`, `Reports/failure_report_<timestamp>.csv` (on failures), `Logs/*.log` | Human touchpoint: Business Owner resolves Data exceptions in `fail/`; Support resolves Technical failures |
| 7 | Full structured extraction (optional companion flow `ocr.py`) | PDF / image files in input folder | `Reports/bl_results.csv` and `Reports/bl_results.json` (25 shipping fields) | Auto; per-file errors isolated in report without aborting batch |
