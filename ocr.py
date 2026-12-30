import argparse
import base64
import csv
import io
import json
import logging
import mimetypes
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import TypeVar

from openai import OpenAI
from pydantic import BaseModel

T = TypeVar("T", bound=BaseModel)

PROJECT_ROOT = Path(__file__).resolve().parent
CONFIG_PATH = PROJECT_ROOT / "Config" / "config.json"
IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".webp", ".gif"}
SUPPORTED_EXTS = {".pdf", *IMAGE_EXTS}

EXTRACT_PROMPT = (
    "Read the entire shipping document (all pages, including scanned text, stamps, "
    "and continuation pages) and extract the structured shipping fields verbatim. "
    "Use 'BL' for Bill of Lading, 'AWB' for Air Waybill, 'FCR' for Forwarder's Cargo Receipt, "
    "or 'OTHER'. Use null for missing scalar fields and [] for missing lists. "
    "Never invent values not present in the document."
)


class ShippingDocument(BaseModel):
    document_type: str
    document_number: str | None
    master_document_number: str | None
    booking_number: str | None
    carrier: str | None
    shipper: str | None
    consignee: str | None
    notify_party: str | None
    vessel_or_flight: str | None
    port_of_loading: str | None
    port_of_discharge: str | None
    place_of_receipt: str | None
    place_of_delivery: str | None
    issue_date: str | None
    shipped_on_board_date: str | None
    freight_terms: str | None
    containers: list[str]
    packages: str | None
    gross_weight: str | None
    chargeable_weight: str | None
    volume_cbm: str | None
    invoice_numbers: list[str]
    po_numbers: list[str]
    exp_numbers: list[str]
    goods_description: str | None


CSV_FIELDS = ["file_name", "status", "error_type", "error", *ShippingDocument.model_fields]


def load_config(config_path: Path = CONFIG_PATH) -> dict:
    if not config_path.is_file():
        return {}
    return json.loads(config_path.read_text(encoding="utf-8"))


def resolve_project_path(raw: str) -> Path:
    path = Path(raw)
    return path if path.is_absolute() else (PROJECT_ROOT / path).resolve()


def load_dotenv(env_path: Path | None = None) -> None:
    path = env_path or (PROJECT_ROOT / ".env")
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


def setup_run_logger(name: str, logs_dir: Path) -> tuple[logging.Logger, Path]:
    logs_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_path = logs_dir / f"{name}_{stamp}.log"
    logger = logging.getLogger(f"{name}_{stamp}")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")

    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setFormatter(fmt)
    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)
    return logger, log_path


DEFAULT_MAX_PDF_MB = 20


class InvalidDocumentError(ValueError):
    """Corrupt, empty, oversized, or unsupported input file (Data error — do not retry)."""

    error_type = "Data"
    error_code = "PDF_INVALID"
    retryable = False


def build_file_input_bytes(filename: str, raw_bytes: bytes, max_pdf_mb: float = DEFAULT_MAX_PDF_MB) -> dict:
    ext = Path(filename).suffix.lower()
    if not raw_bytes:
        raise InvalidDocumentError(f"File is empty (0 bytes): {filename}")

    if ext == ".pdf":
        max_bytes = int(max_pdf_mb * 1024 * 1024)
        if len(raw_bytes) > max_bytes:
            raise InvalidDocumentError(
                f"PDF exceeds {max_pdf_mb:.0f} MB inline limit ({len(raw_bytes) / (1024 * 1024):.1f} MB): {filename}"
            )
        if not raw_bytes.lstrip().startswith(b"%PDF-"):
            raise InvalidDocumentError(f"Invalid or corrupt PDF header (missing %PDF-): {filename}")
        # shortcut: inline base64 is simplest for typical docs; use client.files.create() for large PDFs (>20 MB)
        encoded = base64.b64encode(raw_bytes).decode("ascii")
        return {
            "type": "input_file",
            "filename": Path(filename).name,
            "file_data": f"data:application/pdf;base64,{encoded}",
        }
    if ext in IMAGE_EXTS:
        encoded = base64.b64encode(raw_bytes).decode("ascii")
        mime = mimetypes.guess_type(filename)[0] or "image/png"
        return {
            "type": "input_image",
            "image_url": f"data:{mime};base64,{encoded}",
        }
    raise InvalidDocumentError(f"Unsupported file type '{ext}'. Use PDF or an image ({', '.join(sorted(IMAGE_EXTS))}).")


def build_file_input(path: Path, max_pdf_mb: float = DEFAULT_MAX_PDF_MB) -> dict:
    if not path.is_file():
        raise FileNotFoundError(f"File not found: {path}")
    return build_file_input_bytes(path.name, path.read_bytes(), max_pdf_mb=max_pdf_mb)


def create_client(config: dict | None = None) -> tuple[OpenAI, str]:
    load_dotenv()
    azure_cfg = (config or load_config()).get("azure", {})
    endpoint = os.environ.get("AZURE_OPENAI_ENDPOINT") or azure_cfg.get("endpoint")
    deployment = os.environ.get("AZURE_OPENAI_DEPLOYMENT") or azure_cfg.get("deployment")
    if not endpoint or not deployment:
        raise ValueError("Azure endpoint and deployment must be set in Config/config.json or environment variables.")

    api_key_var = azure_cfg.get("api_key_env_var", "AZURE_OPENAI_API_KEY")
    api_key = os.environ.get(api_key_var)
    if not api_key:
        from azure.identity import DefaultAzureCredential, get_bearer_token_provider

        api_key = get_bearer_token_provider(
            DefaultAzureCredential(),
            "https://cognitiveservices.azure.com/.default",
        )
    max_retries = int(azure_cfg.get("max_retries", 3))
    return OpenAI(base_url=endpoint, api_key=api_key, max_retries=max_retries), deployment


def parse_document_bytes(
    filename: str,
    raw_bytes: bytes,
    schema: type[T],
    prompt: str,
    client: OpenAI,
    deployment: str,
    max_pdf_mb: float = DEFAULT_MAX_PDF_MB,
) -> T:
    response = client.responses.parse(
        model=deployment,
        input=[
            {
                "role": "user",
                "content": [
                    build_file_input_bytes(filename, raw_bytes, max_pdf_mb=max_pdf_mb),
                    {"type": "input_text", "text": prompt},
                ],
            }
        ],
        text_format=schema,
    )
    if response.output_parsed is None:
        raise RuntimeError(f"Model returned no structured output for {filename}")
    return response.output_parsed


def parse_document(
    path: Path,
    schema: type[T],
    prompt: str,
    client: OpenAI,
    deployment: str,
    max_pdf_mb: float = DEFAULT_MAX_PDF_MB,
) -> T:
    if not path.is_file():
        raise FileNotFoundError(f"File not found: {path}")
    return parse_document_bytes(path.name, path.read_bytes(), schema, prompt, client, deployment, max_pdf_mb=max_pdf_mb)


def collect_files(target: Path, exts: set[str] = SUPPORTED_EXTS) -> list[Path]:
    if not target.exists():
        raise FileNotFoundError(f"Path not found: {target}")
    if target.is_file():
        if target.suffix.lower() not in exts:
            raise ValueError(f"Unsupported file type '{target.suffix.lower()}'")
        return [target]
    files = sorted(
        (p for p in target.iterdir() if p.is_file() and p.suffix.lower() in exts),
        key=lambda p: p.name.lower(),
    )
    if not files:
        raise FileNotFoundError(f"No matching files found in: {target}")
    return files


def format_outputs_bytes(records: list[dict]) -> tuple[bytes, bytes]:
    json_bytes = json.dumps(records, indent=2, ensure_ascii=False).encode("utf-8")

    # UTF-8 BOM lets Excel open Unicode text directly without encoding prompts
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=CSV_FIELDS, extrasaction="ignore")
    writer.writeheader()
    for record in records:
        writer.writerow(
            {
                k: "; ".join(v) if isinstance(v, list) else ("" if v is None else v)
                for k, v in record.items()
            }
        )
    return json_bytes, buf.getvalue().encode("utf-8-sig")


def write_outputs(records: list[dict], reports_dir: Path) -> tuple[Path, Path]:
    reports_dir.mkdir(parents=True, exist_ok=True)
    json_path = reports_dir / "bl_results.json"
    csv_path = reports_dir / "bl_results.csv"
    json_bytes, csv_bytes = format_outputs_bytes(records)
    json_path.write_bytes(json_bytes)
    csv_path.write_bytes(csv_bytes)
    return json_path, csv_path


def process_sharepoint_folder(
    input_folder: str,
    reports_folder: str,
    logs_dir: Path,
    workers: int,
    config: dict,
) -> tuple[list[dict], str, str, Path]:
    from backend.sharepoint import create_sharepoint_client, join_rel_path

    logger, log_path = setup_run_logger("ocr", logs_dir)
    sp = create_sharepoint_client(config)
    max_pdf_mb = float(config.get("pipeline", {}).get("max_pdf_mb", DEFAULT_MAX_PDF_MB))
    try:
        items = sp.list_files(input_folder, exts=SUPPORTED_EXTS)
        if not items:
            raise FileNotFoundError(f"No matching files found in SharePoint folder: {sp.display_path(input_folder)}")

        client, deployment = create_client(config)
        results_by_name: dict[str, dict] = {}
        total = len(items)
        logger.info("Starting OCR extraction for %d SharePoint file(s) from %s", total, sp.display_path(input_folder))

        def run_one(item: dict) -> dict:
            try:
                raw_bytes = sp.download_bytes(item["path"])
                doc = parse_document_bytes(
                    item["name"], raw_bytes, ShippingDocument, EXTRACT_PROMPT, client, deployment, max_pdf_mb=max_pdf_mb
                )
                return {"file_name": item["name"], "status": "ok", "error_type": "", "error": None, **doc.model_dump()}
            except InvalidDocumentError as exc:
                return {"file_name": item["name"], "status": "error", "error_type": "Data", "error": str(exc)}
            except Exception as exc:
                return {"file_name": item["name"], "status": "error", "error_type": "Technical", "error": str(exc)}

        done = 0
        with ThreadPoolExecutor(max_workers=max(1, min(workers, total))) as pool:
            for future in as_completed(pool.submit(run_one, it) for it in items):
                record = future.result()
                results_by_name[record["file_name"]] = record
                done += 1
                detail = record.get("document_number") or record.get("error") or ""
                logger.info("[%d/%d] %s: %s -> %s", done, total, record["status"].upper(), record["file_name"], detail)

        ordered = [results_by_name[it["name"]] for it in items]
        json_bytes, csv_bytes = format_outputs_bytes(ordered)
        json_remote = join_rel_path(reports_folder, "bl_results.json")
        csv_remote = join_rel_path(reports_folder, "bl_results.csv")
        sp.upload_bytes(json_remote, json_bytes, content_type="application/json")
        sp.upload_bytes(csv_remote, csv_bytes, content_type="text/csv")
        return ordered, sp.display_path(json_remote), sp.display_path(csv_remote), log_path
    finally:
        sp.close()


def process_path(target: Path, reports_dir: Path, logs_dir: Path, workers: int, config: dict) -> tuple[list[dict], Path, Path, Path]:
    logger, log_path = setup_run_logger("ocr", logs_dir)
    files = collect_files(target)
    client, deployment = create_client(config)
    max_pdf_mb = float(config.get("pipeline", {}).get("max_pdf_mb", DEFAULT_MAX_PDF_MB))
    results_by_name: dict[str, dict] = {}
    total = len(files)
    logger.info("Starting OCR extraction for %d file(s) from %s", total, target)

    def run_one(path: Path) -> dict:
        try:
            doc = parse_document(path, ShippingDocument, EXTRACT_PROMPT, client, deployment, max_pdf_mb=max_pdf_mb)
            return {"file_name": path.name, "status": "ok", "error_type": "", "error": None, **doc.model_dump()}
        except InvalidDocumentError as exc:
            return {"file_name": path.name, "status": "error", "error_type": "Data", "error": str(exc)}
        except Exception as exc:
            return {"file_name": path.name, "status": "error", "error_type": "Technical", "error": str(exc)}

    done = 0
    # shortcut: fixed thread pool without adaptive rate-limit backoff; lower --workers if Azure throttles
    with ThreadPoolExecutor(max_workers=max(1, min(workers, total))) as pool:
        for future in as_completed(pool.submit(run_one, f) for f in files):
            record = future.result()
            results_by_name[record["file_name"]] = record
            done += 1
            detail = record.get("document_number") or record.get("error") or ""
            logger.info("[%d/%d] %s: %s -> %s", done, total, record["status"].upper(), record["file_name"], detail)

    ordered = [results_by_name[f.name] for f in files]
    json_path, csv_path = write_outputs(ordered, reports_dir)
    return ordered, json_path, csv_path, log_path


def main(argv: list[str] | None = None) -> int:
    cfg = load_config()
    paths_cfg = cfg.get("paths", {})
    default_input = str(paths_cfg.get("input_dir", "Input"))
    default_reports = str(paths_cfg.get("reports_dir", "Project Configuration/Output"))
    default_logs = resolve_project_path(paths_cfg.get("local_logs_dir", "Logs"))
    default_workers = int(cfg.get("pipeline", {}).get("workers", 4))

    parser = argparse.ArgumentParser(description="Extract structured shipping fields from BL/AWB PDFs via Azure OpenAI.")
    parser.add_argument("path", nargs="?", default=None, help="Local PDF/image path or SharePoint folder (defaults to SharePoint Input/)")
    parser.add_argument("--out", default=None, help="Output folder (SharePoint folder by default, or local folder for local path)")
    parser.add_argument("--workers", type=int, default=default_workers, help="Parallel API requests (default from Config/config.json)")
    args = parser.parse_args(argv)

    try:
        local_candidate = Path(args.path) if args.path else None
        if local_candidate and local_candidate.exists():
            out_dir = Path(args.out) if args.out else resolve_project_path("Reports")
            records, json_path, csv_path, log_path = process_path(local_candidate, out_dir, default_logs, args.workers, cfg)
        else:
            sp_input = args.path or default_input
            sp_out = args.out or default_reports
            records, json_path, csv_path, log_path = process_sharepoint_folder(sp_input, sp_out, default_logs, args.workers, cfg)
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    ok_count = sum(1 for r in records if r["status"] == "ok")
    err_count = len(records) - ok_count
    print(f"\nDone: {ok_count}/{len(records)} succeeded, {err_count} failed.")
    print(f"JSON: {json_path}")
    print(f"CSV:  {csv_path}")
    print(f"Log:  {log_path}")
    return 0 if err_count == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
