import argparse
import csv
import re
import shutil
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

from pydantic import BaseModel

from ocr import (
    collect_files,
    create_client,
    load_config,
    parse_document,
    resolve_project_path,
    setup_run_logger,
)

INVALID_FILENAME_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]+')
REPORT_FIELDS = ["source_file", "status", "error_type", "invoice_numbers", "output_file", "reason"]

INVOICE_PROMPT = (
    "OCR all pages of this shipping document (including scanned pages and attachments) "
    "and extract ONLY the commercial invoice number(s) (e.g., labeled 'INVOICE NO', "
    "'INV NO', 'INV#', 'COMMERCIAL INVOICE NO'). "
    "Do NOT include B/L, AWB, FCR, PO, EXP, S/C, L/C, Booking, Container, Seal, "
    "or Shipping Bill numbers. Return each invoice number verbatim in invoice_numbers, "
    "or [] if no invoice number is present."
)


class InvoiceExtraction(BaseModel):
    invoice_numbers: list[str]


def build_bl_filename(invoice_numbers: list[str], prefix: str = "BL-", suffix: str = ".pdf") -> str | None:
    parts: list[str] = []
    seen: set[str] = set()
    for raw in invoice_numbers:
        cleaned = re.sub(r"\s+", " ", INVALID_FILENAME_CHARS.sub("_", raw.strip())).strip(" .")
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


def write_csv_report(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=REPORT_FIELDS)
        writer.writeheader()
        writer.writerows(rows)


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

    success_dir.mkdir(parents=True, exist_ok=True)
    fail_dir.mkdir(parents=True, exist_ok=True)
    logger.info("Starting BL rename pipeline for %d PDF(s) from %s", len(pdfs), input_path)

    def ocr_one(pdf: Path) -> tuple[Path, list[str] | None, str | None]:
        try:
            extracted = parse_document(pdf, InvoiceExtraction, INVOICE_PROMPT, client, deployment)
            return pdf, extracted.invoice_numbers, None
        except Exception as exc:
            return pdf, None, str(exc)

    ocr_results: dict[str, tuple[list[str] | None, str | None]] = {}
    total = len(pdfs)
    done = 0

    # shortcut: fixed thread pool without adaptive rate-limit backoff; lower --workers if Azure throttles
    with ThreadPoolExecutor(max_workers=max(1, min(workers, total))) as pool:
        for future in as_completed(pool.submit(ocr_one, pdf) for pdf in pdfs):
            pdf, invoices, err = future.result()
            ocr_results[pdf.name] = (invoices, err)
            done += 1
            tag = ", ".join(invoices) if invoices else (err or "no invoice found")
            logger.info("[%d/%d] OCR %s -> %s", done, total, pdf.name, tag)

    # Route sequentially in sorted order so collision numbering is deterministic and race-free
    transfer = shutil.move if move else shutil.copy2
    report_rows: list[dict] = []
    for pdf in pdfs:
        invoices, err = ocr_results[pdf.name]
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
                    "error_type": "Technical" if err else "Data",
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

    default_input = resolve_project_path(paths_cfg.get("input_dir", "../BL Scaning Document"))
    default_success = resolve_project_path(paths_cfg.get("success_dir", "pipeline_output/success"))
    default_fail = resolve_project_path(paths_cfg.get("fail_dir", "pipeline_output/fail"))
    default_reports = resolve_project_path(paths_cfg.get("reports_dir", "Reports"))
    default_logs = resolve_project_path(paths_cfg.get("logs_dir", "Logs"))
    default_workers = int(pipe_cfg.get("workers", 4))
    default_move = bool(pipe_cfg.get("move_files", False))
    prefix = str(pipe_cfg.get("filename_prefix", "BL-"))

    parser = argparse.ArgumentParser(
        description="OCR BL PDFs, rename to BL-<invoice_number>.pdf, and route to success/ or fail/."
    )
    parser.add_argument("path", nargs="?", type=Path, default=default_input, help="Input PDF file or folder")
    parser.add_argument("--out", type=Path, default=None, help="Override base output folder (creates success/ and fail/)")
    parser.add_argument("--move", action="store_true", default=default_move, help="Move PDFs instead of copying")
    parser.add_argument("--workers", type=int, default=default_workers, help="Parallel API requests")
    args = parser.parse_args(argv)

    success_dir = (args.out / "success") if args.out else default_success
    fail_dir = (args.out / "fail") if args.out else default_fail
    reports_dir = args.out if args.out else default_reports

    try:
        rows, report_path, failure_report, log_path = run_pipeline(
            args.path, success_dir, fail_dir, reports_dir, default_logs, args.move, args.workers, prefix, cfg
        )
    except (FileNotFoundError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    ok = sum(1 for r in rows if r["status"] == "success")
    failed = len(rows) - ok
    print(f"\nDone: {ok}/{len(rows)} -> success/, {failed} -> fail/")
    print(f"Success folder: {success_dir}")
    print(f"Fail folder:    {fail_dir}")
    print(f"Report:         {report_path}")
    if failure_report:
        print(f"Failure report: {failure_report}")
    print(f"Log:            {log_path}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
