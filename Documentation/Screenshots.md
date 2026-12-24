# Screenshots & Execution Evidence — Azure BL OCR & Rename Automation

**Project Name:** Azure BL OCR & Rename Automation  
**Project ID:** EPIC-RPA-BL-OCR-001  
**Version / Date:** v1.0 / 2026-12-23  

## 1. Screenshots Register (Section 4.3)

| Step No. | Screen / System | Screenshot / Evidence File | Description / Fields Shown |
|---|---|---|---|
| 1 | Input Folder (`BL Scaning Document`) | `[Pending capture - Windows Explorer screenshot of input folder]` | Shows 27 source PDFs (Ocean BLs, scanned AWBs, APM FCR) before pipeline execution |
| 2 | Azure AI Foundry / OpenAI Portal | `[Pending capture - Azure Portal deployment screenshot]` | Endpoint configured via `AZURE_OPENAI_ENDPOINT`, deployment `gpt-6.3-astra` (mask API key) |
| 3 | Power Automate Unattended Flow & Machine Group | `[Pending capture - Power Automate portal screenshot]` | Cloud flow trigger, unattended desktop flow invocation, service account connection |
| 4 | Pipeline Execution Console & Run Log | Verified run output recorded below + `Logs/pipeline_*.log` | Progress `[1/27]` through `[27/27]`, extracted invoice numbers, summary counts (`27/27 -> success/, 0 -> fail/`) |
| 5 | Output Folders (`pipeline_output/success/`, `fail/`) & `Reports/pipeline_report.csv` | Verified output listing below + `Reports/pipeline_report.csv` | Renamed `BL-<invoice_number>.pdf` files and Excel-ready audit report CSV |

## 2. Verified Baseline Run Evidence (2026-12-23)

### CLI Execution Output (`pipeline.py` — 35s total, 4 concurrent workers)
```text
[1/27] OCR ACCESS GLOBAL LOGISTICS.pdf -> CIPLQUET26US0582
[2/27] OCR APM-FCR.pdf -> G2329KI26SP4060
[3/27] OCR awb-efl.pdf -> G2382UQ26TOR3704
[4/27] OCR apl.pdf -> E09976SC26-3839
[5/27] OCR awb-maersk.pdf -> C4754UQ26NY1720
...
[22/27] OCR MAERSK WEB OBL (1).pdf -> E10210US26-4094
[25/27] OCR MSC (1).pdf -> E210176US26-0511
[27/27] OCR World Port Logistics Ltd.pdf -> C4719IAC26CH1422

Done: 27/27 -> success/, 0 -> fail/
```

### Sample Renamed Files in `pipeline_output/success/`
```text
BL-C4637LV26PA0603.pdf
BL-C4656UQ26EU1488.pdf
BL-C4754UQ26NY1720.pdf
BL-CIPLQUET26US0582.pdf
BL-E09976SC26-3839.pdf
BL-E10210US26-4094.pdf
BL-G2329KI26SP4060.pdf
... (27 files total; fail/ = 0 files)
```
