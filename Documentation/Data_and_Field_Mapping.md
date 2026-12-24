# Data and Field-Level Mapping — Azure BL OCR & Rename Automation

**Project Name:** Azure BL OCR & Rename Automation  
**Project ID:** EPIC-RPA-BL-OCR-001  
**Version / Date:** v1.0 / 2026-12-23  

## 1. BL Rename & Routing Pipeline (`pipeline.py`)

| Step No. | Source (System / File / Header) | Rule / Formula | Target Field / Artifact | Required (Y/N) | Manual Input / Gap |
|---|---|---|---|---|---|
| 1 | Input PDF (`BL Scaning Document\*.pdf`) | Base64-encode PDF and send all pages via Azure OpenAI `responses.parse` (`gpt-6.3-astra`) | `InvoiceExtraction.invoice_numbers` | Y | PDFs >20 MB require Files API upgrade (noted in code shortcut) |
| 2 | PDF body / attachment labels (`INVOICE NO`, `INV NO`, `INV#`, `COMMERCIAL INVOICE NO`) | Extract verbatim commercial invoice number(s); exclude B/L, AWB, FCR, PO, EXP, S/C, L/C, Booking, Container, Seal, Shipping Bill numbers | `invoice_numbers` (`list[str]`) | Y | If no invoice number is printed on the BL, file routes to `fail/` for manual lookup |
| 3 | `invoice_numbers` | Replace invalid Windows filename chars `[<>:"/\\|?*]` with `_`, collapse whitespace, deduplicate case-insensitively, join with `_`, prefix `BL-`, cap stem at 150 chars, append `.pdf` | Renamed file `pipeline_output/success/BL-<invoice>.pdf` | Y | Duplicate invoice numbers across two PDFs receive ` (2)`, ` (3)` suffix so nothing is overwritten |
| 4 | Pipeline execution outcome | `status = "success"` if valid filename built else `"fail"`; `error_type = "Technical"` on exception or `"Data"` if no invoice found | `Reports/pipeline_report.csv` & `Reports/failure_report_<ts>.csv` | Y | Human review required only for rows in `failure_report_*.csv` |

### Verified Sample Outputs (27 Real Shipping Documents, 2026-12-23)
| Source PDF | Doc Type | Extracted Invoice No. | Renamed Output File |
|---|---|---|---|
| `ACCESS GLOBAL LOGISTICS.pdf` | BL | `CIPLQUET26US0582` | `BL-CIPLQUET26US0582.pdf` |
| `apl.pdf` | BL | `E09976SC26-3839` | `BL-E09976SC26-3839.pdf` |
| `APM-FCR.pdf` | FCR | `G2329KI26SP4060` | `BL-G2329KI26SP4060.pdf` |
| `awb-maersk.pdf` | AWB (scanned) | `C4754UQ26NY1720` | `BL-C4754UQ26NY1720.pdf` |
| `MAERSK WEB OBL (1).pdf` | BL | `E10210US26-4094` | `BL-E10210US26-4094.pdf` |
| `MSC (1).pdf` | BL | `E210176US26-0511` | `BL-E210176US26-0511.pdf` |
| `ONE (1).pdf` | BL | `E10231US26-3979` | `BL-E10231US26-3979.pdf` |

*(Full 27/27 mapping is recorded in `Reports/pipeline_report.csv`.)*

---

## 2. Full Structured Shipping Extraction (`ocr.py`)

Outputs: `Reports/bl_results.json` (nested JSON) and `Reports/bl_results.csv` (UTF-8 BOM CSV for Excel; list fields joined with `"; "`).

| Step No. | Source Label on BL / AWB / FCR | Rule / Formula | Target Field | Required (Y/N) | Manual Input / Gap |
|---|---|---|---|---|---|
| 1 | Source filename | Original file basename | `file_name` | Y | None |
| 2 | Run status & error classification | `"ok"` or `"error"`; `"Technical"` on API/file exception | `status`, `error_type`, `error` | Y | None |
| 3 | Document header / title | Classify as `BL`, `AWB`, `FCR`, or `OTHER` | `document_type` | Y | Multimodal sea+air forms may classify as `OTHER` |
| 4 | B/L No. / HAWB No. / Receipt No. | Verbatim string | `document_number` | Y | None |
| 5 | Master B/L No. / MAWB No. | Verbatim string or `null` | `master_document_number` | N | Present mainly on House AWBs/BLs |
| 6 | Booking No. / Reference No. | Verbatim string or `null` | `booking_number` | N | Optional on FCR/AWB |
| 7 | Carrier / Issuing Airline / Forwarder | Verbatim name | `carrier` | N | None |
| 8 | Shipper box (including continuation footnotes) | Verbatim multiline text | `shipper` | Y | None |
| 9 | Consignee box | Verbatim multiline text | `consignee` | Y | None |
| 10 | Notify Party & Also Notify boxes | Verbatim multiline text or `null` | `notify_party` | N | Some AWBs omit notify party |
| 11 | Vessel / Voyage or Flight / Date | Verbatim string or `null` | `vessel_or_flight` | N | Multi-leg flights joined verbatim |
| 12 | Port of Loading / Airport of Departure | Verbatim string or `null` | `port_of_loading` | Y | None |
| 13 | Port of Discharge / Airport of Destination | Verbatim string or `null` | `port_of_discharge` | Y | None |
| 14 | Place of Receipt / Place of Delivery | Verbatim string or `null` | `place_of_receipt`, `place_of_delivery` | N | Multimodal BLs & FCRs only |
| 15 | Date of Issue / Executed On | Verbatim date string or `null` | `issue_date` | N | Raw date format varies by carrier |
| 16 | Shipped on Board / Sailing / Receipt Date | Verbatim date string or `null` | `shipped_on_board_date` | N | Often omitted on AWBs |
| 17 | Freight Prepaid / Collect / Incoterms | Verbatim string or `null` | `freight_terms` | N | None |
| 18 | Container No. / Seal No. | List of verbatim strings (`; `-joined in CSV) | `containers` | N | Empty `[]` for air shipments (AWB) |
| 19 | No. of Packages / Cartons / Pieces | Verbatim string or `null` | `packages` | N | None |
| 20 | Gross Weight / Chargeable Weight / Volume | Verbatim values with units or `null` | `gross_weight`, `chargeable_weight`, `volume_cbm` | N | Chargeable weight applies primarily to AWBs |
| 21 | Commercial Invoice No.(s) | List of verbatim invoice numbers (`; `-joined in CSV) | `invoice_numbers` | Y | Primary key used by `pipeline.py` for file renaming |
| 22 | PO / Style / Order No.(s) | List of verbatim strings (`; `-joined in CSV) | `po_numbers` | N | None |
| 23 | EXP / Shipping Bill / S/C / L/C No.(s) | List of verbatim strings (`; `-joined in CSV) | `exp_numbers` | N | Common on Bangladesh garment export docs |
| 24 | Description of Goods / Marks | Verbatim summary text or `null` | `goods_description` | N | None |
