import argparse
import csv
import io
import re
import shutil
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

from pydantic import BaseModel

from ocr import (
    DEFAULT_MAX_PDF_MB,
    InvalidDocumentError,
    collect_files,
    create_client,
    load_config,
    parse_document,
    parse_document_bytes,
    resolve_project_path,
    setup_run_logger,
)

INVALID_FILENAME_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]+')
INVOICE_LABEL_PREFIX = re.compile(
    r"^(?:(?:commercial\s+)?invoice(?:\s*(?:no\.?|number|#))?\s*[:#.]?\s*"
    r"|inv\.?\s*(?:no\.?|number)\s*[:#.]?\s*"
    r"|inv\s*[:#]\s*)",
    re.IGNORECASE,
)
TRAILING_DATE_RE = re.compile(r"\s+(?:invoice\s+)?(?:date|dt)\b.*$", re.IGNORECASE)
PLACEHOLDER_INVOICES = {"n/a", "na", "none", "null", "nil", "unknown", "as per invoice"}
REPORT_FIELDS = ["source_file", "status", "error_type", "invoice_numbers", "output_file", "reason"]

INVOICE_PROMPT = (
    "OCR every page of this shipping document (including scanned pages, attachments, "
    "and continuation/follow-on pages) and extract ONLY the commercial invoice number(s) "
    "(e.g., labeled 'INVOICE NO', 'INV NO', 'INV#', 'INV:', 'Invoice Number', or 'COMMERCIAL INVOICE NO'; "
    "the label or value may wrap onto the next line). "
    "Return ONLY the raw invoice code itself — strip any label prefix, trailing punctuation (',', ';', '.'), "
    "and adjacent dates ('DT:', 'DATE:'). "
    "Do NOT include B/L, AWB, FCR, PO, Style, HS Code, EXP, S/C, L/C, Booking, Container, Seal, "
    "Shipping Bill, Bill of Entry, Document/Reference, DO, UD, Tax/BIN/EORI, or placeholder text like 'AS PER INVOICE'. "
    "Return each unique invoice number in invoice_numbers, or [] if none is present."
)


class InvoiceExtraction(BaseModel):
    invoice_numbers: list[str]


def clean_invoice_numbers(invoice_numbers: list[str]) -> list[str]:
    cleaned_list: list[str] = []
    seen: set[str] = set()
    for raw in invoice_numbers:
        val = re.sub(r"\s+", " ", raw.strip())
        if val.lower() in PLACEHOLDER_INVOICES:
            continue
        val = INVOICE_LABEL_PREFIX.sub("", val)
        val = TRAILING_DATE_RE.sub("", val)
        val = val.strip(" \t\r\n.,;:")
        if not val or val.lower() in PLACEHOLDER_INVOICES or not any(ch.isalnum() for ch in val):
            continue
        key = val.lower()
        if key not in seen:
            seen.add(key)
            cleaned_list.append(val)
    return cleaned_list


def build_bl_filename(invoice_numbers: list[str], prefix: str = "BL-", suffix: str = ".pdf") -> str | None:
    parts: list[str] = []
    seen: set[str] = set()
    for inv in clean_invoice_numbers(invoice_numbers):
        cleaned = re.sub(r"\s+", " ", INVALID_FILENAME_CHARS.sub("_", inv)).strip(" .")
        if cleaned and cleaned.lower() not in seen:
            seen.add(cleaned.lower())
            parts.append(cleaned)
    if not parts:
        return None
    stem = f"{prefix}{'_'.join(parts)}"[:150].rstrip(" ._")
    return f"{stem}{suffix}"


def unique_dest_path(directory: Path, filename: str) -> Path:
    candidate = directory / filename
    if not candidate.exists():
        return candidate
    stem, suffix = Path(filename).stem, Path(filename).suffix
    counter = 2
    while (candidate := directory / f"{stem} ({counter}){suffix}").exists():
        counter += 1
    return candidate


def format_csv_report_bytes(rows: list[dict]) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=REPORT_FIELDS)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8-sig")


def write_csv_report(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(format_csv_report_bytes(rows))


def run_sharepoint_pipeline(
    input_folder: str,
    archive_folder: str,
    success_folder: str,
    fail_folder: str,
    reports_folder: str,
    logs_dir: Path,
    move: bool,
    workers: int,
    prefix: str,
    config: dict,
) -> tuple[list[dict], str, str | None, Path]:
    from backend.sharepoint import create_sharepoint_client, join_rel_path

    logger, log_path = setup_run_logger("pipeline", logs_dir)
    sp = create_sharepoint_client(config)
    max_pdf_mb = float(config.get("pipeline", {}).get("max_pdf_mb", DEFAULT_MAX_PDF_MB))
    try:
        items = sp.list_files(input_folder, exts={".pdf"})
        if not items:
            raise FileNotFoundError(f"No PDF files found in SharePoint folder: {sp.display_path(input_folder)}")

        client, deployment = create_client(config)
        logger.info("Starting BL rename pipeline for %d SharePoint PDF(s) from %s", len(items), sp.display_path(input_folder))

        def ocr_one(item: dict) -> tuple[dict, bytes | None, list[str] | None, str | None, str]:
            try:
                raw_bytes = sp.download_bytes(item["path"])
                extracted = parse_document_bytes(
                    item["name"], raw_bytes, InvoiceExtraction, INVOICE_PROMPT, client, deployment, max_pdf_mb=max_pdf_mb
                )
                return item, raw_bytes, clean_invoice_numbers(extracted.invoice_numbers), None, ""
            except InvalidDocumentError as exc:
                return item, None, None, str(exc), "Data"
            except Exception as exc:
                return item, None, None, str(exc), "Technical"

        ocr_results: dict[str, tuple[bytes | None, list[str] | None, str | None, str]] = {}
        total = len(items)
        done = 0

        with ThreadPoolExecutor(max_workers=max(1, min(workers, total))) as pool:
            for future in as_completed(pool.submit(ocr_one, it) for it in items):
                item, raw_bytes, invoices, err, err_type = future.result()
                ocr_results[item["name"]] = (raw_bytes, invoices, err, err_type)
                done += 1
                tag = ", ".join(invoices) if invoices else (err or "no invoice found")
                logger.info("[%d/%d] OCR %s -> %s", done, total, item["name"], tag)

        report_rows: list[dict] = []
        for item in items:
            raw_bytes, invoices, err, err_type = ocr_results[item["name"]]
            new_name = build_bl_filename(invoices or [], prefix=prefix, suffix=".pdf") if err is None else None
            if new_name and raw_bytes is not None:
                dest_remote = sp.unique_remote_path(success_folder, new_name)
                sp.upload_bytes(dest_remote, raw_bytes, content_type="application/pdf")
                if move:
                    arch_remote = sp.unique_remote_path(archive_folder, item["name"])
                    sp.move_item(item["path"], archive_folder, new_name=Path(arch_remote).name)
                report_rows.append(
                    {
                        "source_file": item["name"],
                        "status": "success",
                        "error_type": "",
                        "invoice_numbers": "; ".join(invoices or []),
                        "output_file": sp.display_path(dest_remote),
                        "reason": "",
                    }
                )
            else:
                dest_remote = sp.unique_remote_path(fail_folder, item["name"])
                if move:
                    sp.move_item(item["path"], fail_folder, new_name=Path(dest_remote).name)
                else:
                    file_bytes = raw_bytes if raw_bytes is not None else sp.download_bytes(item["path"])
                    sp.upload_bytes(dest_remote, file_bytes, content_type="application/pdf")
                report_rows.append(
                    {
                        "source_file": item["name"],
                        "status": "fail",
                        "error_type": err_type or ("Technical" if err else "Data"),
                        "invoice_numbers": "",
                        "output_file": sp.display_path(dest_remote),
                        "reason": err or "No invoice number found",
                    }
                )

        report_remote = join_rel_path(reports_folder, "pipeline_report.csv")
        sp.upload_bytes(report_remote, format_csv_report_bytes(report_rows), content_type="text/csv")

        failures = [r for r in report_rows if r["status"] == "fail"]
        failure_report_display: str | None = None
        if failures:
            stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            fail_remote = join_rel_path(reports_folder, f"failure_report_{stamp}.csv")
            sp.upload_bytes(fail_remote, format_csv_report_bytes(failures), content_type="text/csv")
            failure_report_display = sp.display_path(fail_remote)
            logger.warning("Generated failure report (%d item(s)): %s", len(failures), failure_report_display)

        logger.info("Completed: %d succeeded, %d failed.", total - len(failures), len(failures))
        return report_rows, sp.display_path(report_remote), failure_report_display, log_path
    finally:
        sp.close()


def run_pipeline(
    input_path: Path,
    success_dir: Path,
    fail_dir: Path,
    reports_dir: Path,
    logs_dir: Path,
    move: bool,
    workers: int,
    prefix: str,
    config: dict,
) -> tuple[list[dict], Path, Path | None, Path]:
    logger, log_path = setup_run_logger("pipeline", logs_dir)
    pdfs = collect_files(input_path, exts={".pdf"})
    client, deployment = create_client(config)
    max_pdf_mb = float(config.get("pipeline", {}).get("max_pdf_mb", DEFAULT_MAX_PDF_MB))

    success_dir.mkdir(parents=True, exist_ok=True)
    fail_dir.mkdir(parents=True, exist_ok=True)
    logger.info("Starting BL rename pipeline for %d PDF(s) from %s", len(pdfs), input_path)

    def ocr_one(pdf: Path) -> tuple[Path, list[str] | None, str | None, str]:
        try:
            extracted = parse_document(pdf, InvoiceExtraction, INVOICE_PROMPT, client, deployment, max_pdf_mb=max_pdf_mb)
            return pdf, clean_invoice_numbers(extracted.invoice_numbers), None, ""
        except InvalidDocumentError as exc:
            return pdf, None, str(exc), "Data"
        except Exception as exc:
            return pdf, None, str(exc), "Technical"

    ocr_results: dict[str, tuple[list[str] | None, str | None, str]] = {}
    total = len(pdfs)
    done = 0

    # shortcut: fixed thread pool without adaptive rate-limit backoff; lower --workers if Azure throttles
    with ThreadPoolExecutor(max_workers=max(1, min(workers, total))) as pool:
        for future in as_completed(pool.submit(ocr_one, pdf) for pdf in pdfs):
            pdf, invoices, err, err_type = future.result()
            ocr_results[pdf.name] = (invoices, err, err_type)
            done += 1
            tag = ", ".join(invoices) if invoices else (err or "no invoice found")
            logger.info("[%d/%d] OCR %s -> %s", done, total, pdf.name, tag)

    # Route sequentially in sorted order so collision numbering is deterministic and race-free
    transfer = shutil.move if move else shutil.copy2
    report_rows: list[dict] = []
    for pdf in pdfs:
        invoices, err, err_type = ocr_results[pdf.name]
        new_name = build_bl_filename(invoices or [], prefix=prefix, suffix=pdf.suffix.lower()) if err is None else None
        if new_name:
            dest = unique_dest_path(success_dir, new_name)
            transfer(str(pdf), str(dest))
            report_rows.append(
                {
                    "source_file": pdf.name,
                    "status": "success",
                    "error_type": "",
                    "invoice_numbers": "; ".join(invoices or []),
                    "output_file": str(dest),
                    "reason": "",
                }
            )
        else:
            dest = unique_dest_path(fail_dir, pdf.name)
            transfer(str(pdf), str(dest))
            report_rows.append(
                {
                    "source_file": pdf.name,
                    "status": "fail",
                    "error_type": err_type or ("Technical" if err else "Data"),
                    "invoice_numbers": "",
                    "output_file": str(dest),
                    "reason": err or "No invoice number found",
                }
            )

    report_path = reports_dir / "pipeline_report.csv"
    write_csv_report(report_path, report_rows)

    failures = [r for r in report_rows if r["status"] == "fail"]
    failure_report_path: Path | None = None
    if failures:
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        failure_report_path = reports_dir / f"failure_report_{stamp}.csv"
        write_csv_report(failure_report_path, failures)
        logger.warning("Generated failure report (%d item(s)): %s", len(failures), failure_report_path)

    logger.info("Completed: %d succeeded, %d failed.", total - len(failures), len(failures))
    return report_rows, report_path, failure_report_path, log_path


def main(argv: list[str] | None = None) -> int:
    cfg = load_config()
    paths_cfg = cfg.get("paths", {})
    pipe_cfg = cfg.get("pipeline", {})

    default_input = str(paths_cfg.get("input_dir", "Input"))
    default_archive = str(paths_cfg.get("archive_dir", "Project Configuration/Archive"))
    default_success = str(paths_cfg.get("success_dir", "Success"))
    default_fail = str(paths_cfg.get("fail_dir", "Fail"))
    default_reports = str(paths_cfg.get("reports_dir", "Project Configuration/Output"))
    default_logs = resolve_project_path(paths_cfg.get("local_logs_dir", "Logs"))
    default_workers = int(pipe_cfg.get("workers", 4))
    default_move = bool(pipe_cfg.get("move_files", False))
    prefix = str(pipe_cfg.get("filename_prefix", "BL-"))

    parser = argparse.ArgumentParser(
        description="OCR BL PDFs, rename to BL-<invoice_number>.pdf, and route to Success/ or Fail/."
    )
    parser.add_argument("path", nargs="?", default=None, help="Local PDF/folder or SharePoint folder (defaults to SharePoint Input/)")
    parser.add_argument("--out", type=Path, default=None, help="Local output override (only used when passing a local path)")
    parser.add_argument(
        "--move",
        action=argparse.BooleanOptionalAction,
        default=default_move,
        help="Archive/move originals out of Input/ (use --no-move to copy instead)",
    )
    parser.add_argument("--workers", type=int, default=default_workers, help="Parallel API requests")
    args = parser.parse_args(argv)

    try:
        local_candidate = Path(args.path) if args.path else None
        if local_candidate and local_candidate.exists():
            base_out = args.out or resolve_project_path("pipeline_output")
            success_dir = base_out / "success"
            fail_dir = base_out / "fail"
            rows, report_path, failure_report, log_path = run_pipeline(
                local_candidate, success_dir, fail_dir, base_out, default_logs, args.move, args.workers, prefix, cfg
            )
            success_label, fail_label = str(success_dir), str(fail_dir)
        else:
            sp_input = args.path or default_input
            rows, report_path, failure_report, log_path = run_sharepoint_pipeline(
                sp_input,
                default_archive,
                default_success,
                default_fail,
                default_reports,
                default_logs,
                args.move,
                args.workers,
                prefix,
                cfg,
            )
            success_label, fail_label = default_success, default_fail
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    ok = sum(1 for r in rows if r["status"] == "success")
    failed = len(rows) - ok
    print(f"\nDone: {ok}/{len(rows)} -> {success_label}, {failed} -> {fail_label}")
    print(f"Success folder: {success_label}")
    print(f"Fail folder:    {fail_label}")
    print(f"Report:         {report_path}")
    if failure_report:
        print(f"Failure report: {failure_report}")
    print(f"Log:            {log_path}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
