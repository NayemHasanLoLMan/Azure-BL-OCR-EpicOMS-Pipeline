"""Unit and optional --live SharePoint Graph API verification for the BL OCR pipeline."""

import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

import backend.app as app_mod
import backend.engine as engine_mod
import backend.erp_rpa as rpa_mod
import ocr
import pipeline
from backend.sharepoint import (
    SharePointNotFoundError,
    SharePointPermissionError,
    create_sharepoint_client,
    join_rel_path,
    normalize_rel_path,
)


class FakeSharePoint:
    """In-memory SharePointClient stand-in for deterministic engine/API tests."""

    def __init__(self, read_only: bool = False) -> None:
        self.site_url = "https://example.sharepoint.com/sites/CLAutomations"
        self.base_folder = "CnL Automations/Original BL Upload"
        self.read_only = read_only
        self.files: dict[str, bytes] = {}
        self.folders: set[str] = {
            "Input", "Archive", "Success", "Fail", "Output", "MonthlyReport", "Logs", "Logs/rpa_screenshots"
        }

    def close(self) -> None:
        pass

    def full_path(self, rel_path: str = "") -> str:
        return join_rel_path(self.base_folder, rel_path)

    def display_path(self, rel_path: str = "") -> str:
        return f"sharepoint://sites/CLAutomations/{self.full_path(rel_path)}"

    def health_check(self, folder: str = "") -> dict:
        return {"connected": True, "site_url": self.site_url, "folder": self.full_path(folder)}

    def folder_exists(self, rel_path: str) -> bool:
        return normalize_rel_path(rel_path) in self.folders

    def file_exists(self, rel_path: str) -> bool:
        return normalize_rel_path(rel_path) in self.files

    def get_item(self, rel_path: str) -> dict:
        norm = normalize_rel_path(rel_path)
        if norm not in self.files:
            raise SharePointNotFoundError(norm, status_code=404)
        return {
            "id": f"id-{norm}",
            "name": norm.split("/")[-1],
            "path": norm,
            "size": len(self.files[norm]),
            "eTag": f"etag-{len(self.files[norm])}",
            "lastModifiedDateTime": "2026-12-27T00:00:00Z",
            "webUrl": f"{self.site_url}/{norm}",
            "is_folder": False,
        }

    def list_items(self, folder: str = "") -> list[dict]:
        prefix = normalize_rel_path(folder)
        out = []
        for path, data in sorted(self.files.items()):
            parent = "/".join(path.split("/")[:-1])
            if parent == prefix:
                out.append(self.get_item(path))
        return out

    def list_files(self, folder: str = "", exts: set[str] | None = None) -> list[dict]:
        allowed = {e.lower() for e in exts} if exts else None
        return [
            it for it in self.list_items(folder)
            if allowed is None or Path(it["name"]).suffix.lower() in allowed
        ]

    def unique_remote_path(self, folder: str, filename: str) -> str:
        norm_folder = normalize_rel_path(folder)
        existing = {it["name"].lower() for it in self.list_items(norm_folder)}
        candidate = filename
        if candidate.lower() in existing:
            stem, suffix = Path(filename).stem, Path(filename).suffix
            n = 2
            while f"{stem} ({n}){suffix}".lower() in existing:
                n += 1
            candidate = f"{stem} ({n}){suffix}"
        return join_rel_path(norm_folder, candidate)

    def download_bytes(self, rel_path: str) -> bytes:
        norm = normalize_rel_path(rel_path)
        if norm not in self.files:
            raise SharePointNotFoundError(norm, status_code=404)
        return self.files[norm]

    def download_to_file(self, rel_path: str, local_path: Path) -> Path:
        local_path.parent.mkdir(parents=True, exist_ok=True)
        local_path.write_bytes(self.download_bytes(rel_path))
        return local_path

    def upload_bytes(self, rel_path: str, data: bytes, content_type: str | None = None) -> dict:
        if self.read_only:
            raise SharePointPermissionError("Access denied (read-only)", status_code=403)
        norm = normalize_rel_path(rel_path)
        self.files[norm] = data
        return self.get_item(norm)

    def move_item(self, src_rel_path: str, dest_folder: str, new_name: str | None = None) -> dict:
        if self.read_only:
            raise SharePointPermissionError("Access denied (read-only)", status_code=403)
        src = normalize_rel_path(src_rel_path)
        data = self.files.pop(src)
        target = join_rel_path(dest_folder, new_name or src.split("/")[-1])
        self.files[target] = data
        return self.get_item(target)

    def delete_item(self, rel_path: str) -> None:
        if self.read_only:
            raise SharePointPermissionError("Access denied (read-only)", status_code=403)
        self.files.pop(normalize_rel_path(rel_path), None)


def test_path_helpers() -> None:
    assert normalize_rel_path(r"\Input\sub/file.pdf") == "Input/sub/file.pdf"
    assert join_rel_path("CnL Automations/Original BL Upload", "Input", "a.pdf") == "CnL Automations/Original BL Upload/Input/a.pdf"
    try:
        normalize_rel_path("../secret.env")
        raise AssertionError("Expected ValueError for path traversal")
    except ValueError:
        pass
    assert hasattr(rpa_mod, "ERPPortalSession")
    assert hasattr(ocr, "parse_document_bytes")
    assert hasattr(pipeline, "run_sharepoint_pipeline")


def test_engine_and_api_with_fake_sharepoint() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        fake_sp = FakeSharePoint()
        fake_sp.files["Input/sample_bl.pdf"] = b"%PDF-1.4 sample content"
        cfg = {
            "project_name": "Test",
            "project_id": "TEST-1",
            "azure": {"endpoint": "https://example/openai/v1", "deployment": "gpt-6.3-astra"},
            "paths": {
                "input_dir": "Input",
                "archive_dir": "Archive",
                "success_dir": "Success",
                "fail_dir": "Fail",
                "logs_dir": str(Path(tmp) / "Logs"),
                "reports_dir": "Output",
                "monthly_report_dir": "MonthlyReport",
            },
            "pipeline": {"filename_prefix": "BL-", "move_files": True, "workers": 1},
            "watcher": {"auto_start": False, "stability_wait_seconds": 0},
            "epicoms": {"mode": "http", "endpoint_url": "https://erp.example/upload"},
            "api": {"db_path": str(Path(tmp) / "Logs" / "state.db")},
        }

        eng = engine_mod.PipelineEngine(config=cfg, sharepoint=fake_sp)
        try:
            # Verify rename + archive + report upload using mocked OCR
            job = eng.store.create_job("sample_bl.pdf", "Input/sample_bl.pdf", "fp-1")
            eng.store.update_job(
                job["job_id"], po_numbers=["45001234"], invoice_numbers=["INV-2026-001"]
            )
            assert eng._rename_to_success(job["job_id"]) is True
            assert "Success/BL-45001234.pdf" in fake_sp.files
            assert "Archive/sample_bl.pdf" in fake_sp.files
            assert "Input/sample_bl.pdf" not in fake_sp.files

            eng._sync_reports(write_failure_report=False)
            assert "Output/pipeline_report.csv" in fake_sp.files
            assert "MonthlyReport/Monthly_Performance_Report.csv" in fake_sp.files

            # Verify FastAPI health + reports endpoints against SharePoint
            # Prevent the repository's production auto-start setting from starting
            # watcher/RPA workers while this test exercises the API synchronously.
            with patch.object(app_mod, "load_config", return_value={"watcher": {"auto_start": False}}):
                app = app_mod.create_app(engine=eng)
            with TestClient(app) as client:
                h = client.get("/api/v1/health")
                assert h.status_code == 200
                body = h.json()
                assert body["storage_mode"] == "sharepoint_api"
                assert body["sharepoint_connected"] is True

                rep = client.get("/api/v1/reports")
                assert rep.status_code == 200
                names = {r["filename"] for r in rep.json()["reports"]}
                assert "pipeline_report.csv" in names
                assert "Monthly_Performance_Report.csv" in names

                dl = client.get("/api/v1/reports/pipeline_report.csv")
                assert dl.status_code == 200
                assert b"INV-2026-001" in dl.content
                assert b"45001234" in dl.content

                # Verify read-only SharePoint returns 403 on upload and caches fallback report instead of crashing
                fake_sp.read_only = True
                up = client.post("/api/v1/jobs/upload", files={"file": ("test.pdf", b"%PDF-1.4 hi", "application/pdf")})
                assert up.status_code == 403
                eng._sync_reports(write_failure_report=False)
                assert (eng.reports_fallback_dir / "pipeline_report.csv").is_file()
        finally:
            eng.shutdown()


def test_live_sharepoint_pull() -> None:
    sp = create_sharepoint_client()
    try:
        health = sp.health_check("Input")
        assert health["connected"] is True
        archive_files = sp.list_files("Archive", exts={".pdf"})
        output_files = sp.list_files("Output")
        print(f"LIVE health: OK ({health['folder']})")
        print(f"LIVE Archive PDFs: {[f['name'] for f in archive_files]}")
        print(f"LIVE Output files: {[f['name'] for f in output_files]}")
        if archive_files:
            data = sp.download_bytes(archive_files[0]["path"])
            assert data.lstrip().startswith(b"%PDF-")
            print(f"LIVE Download OK: {archive_files[0]['name']} ({len(data)} bytes, valid %PDF header)")
    finally:
        sp.close()


if __name__ == "__main__":
    test_path_helpers()
    test_engine_and_api_with_fake_sharepoint()
    print("UNIT TESTS PASSED")
    if "--live" in sys.argv:
        test_live_sharepoint_pull()
        print("LIVE SHAREPOINT PULL PASSED")
