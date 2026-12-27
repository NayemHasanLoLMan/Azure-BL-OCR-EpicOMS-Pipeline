import mimetypes
import os
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlparse

import requests

GRAPH_BASE = "https://graph.microsoft.com/v1.0"
TOKEN_URL_TEMPLATE = "https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
SIMPLE_UPLOAD_LIMIT = 4 * 1024 * 1024  # Microsoft Graph simple PUT limit (4 MB)
CHUNK_SIZE = 320 * 1024 * 10  # 3.2 MiB (Graph requires multiples of 320 KiB)
RETRYABLE_STATUSES = {429, 500, 502, 503, 504}


class SharePointError(RuntimeError):
    """Base error for Microsoft Graph SharePoint API operations."""

    error_type = "Technical"
    error_code = "SHAREPOINT_ERROR"
    retryable = True

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class SharePointAuthError(SharePointError):
    """Entra ID token acquisition or 401 auth failure (non-retryable — trips auth circuit breaker)."""

    error_code = "SHAREPOINT_AUTH_FAILED"
    retryable = False


class SharePointPermissionError(SharePointError):
    """HTTP 403 accessDenied — app lacks required Sites.Selected role (e.g. write)."""

    error_code = "SHAREPOINT_PERMISSION_DENIED"
    retryable = False


class SharePointNotFoundError(SharePointError):
    """HTTP 404 item/folder/site not found."""

    error_code = "SHAREPOINT_NOT_FOUND"
    retryable = False


def normalize_rel_path(path: str) -> str:
    cleaned = path.replace("\\", "/").strip().strip("/")
    parts = [p for p in cleaned.split("/") if p and p != "."]
    if any(p == ".." for p in parts):
        raise ValueError(f"Path traversal is not allowed in SharePoint path: {path!r}")
    return "/".join(parts)


def join_rel_path(*segments: str) -> str:
    parts: list[str] = []
    for seg in segments:
        norm = normalize_rel_path(seg)
        if norm:
            parts.append(norm)
    return "/".join(parts)


def _encode_graph_path(full_path: str) -> str:
    return quote(normalize_rel_path(full_path), safe="/")


def _parse_site_url(site_url: str) -> tuple[str, str]:
    parsed = urlparse(site_url.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"Invalid SHAREPOINT_SITE_URL: {site_url!r}")
    site_path = parsed.path.rstrip("/")
    return parsed.netloc, site_path


def _extract_graph_error(resp: requests.Response) -> str:
    try:
        err = resp.json().get("error", {})
        code = err.get("code", "")
        msg = err.get("message", "")
        if code or msg:
            return f"{code}: {msg}".strip(": ")
    except Exception:
        pass
    return (resp.text or resp.reason or f"HTTP {resp.status_code}")[:300]


class SharePointClient:
    """Thread-safe Microsoft Graph client for SharePoint document libraries."""

    def __init__(
        self,
        tenant_id: str,
        client_id: str,
        client_secret: str,
        site_url: str,
        base_folder: str = "",
        drive_name: str = "",
        timeout_seconds: float = 30.0,
        max_retries: int = 3,
    ) -> None:
        if not tenant_id or not client_id or not client_secret:
            raise SharePointAuthError(
                "SharePoint credentials missing. Set SHAREPOINT_TENANT_ID, "
                "SHAREPOINT_CLIENT_ID, and SHAREPOINT_CLIENT_SECRET in .env."
            )
        if not site_url:
            raise ValueError("SHAREPOINT_SITE_URL must be configured in .env or Config/config.json.")

        self.tenant_id = tenant_id.strip()
        self.client_id = client_id.strip()
        self.client_secret = client_secret.strip()
        self.site_url = site_url.strip().rstrip("/")
        self.hostname, self.site_path = _parse_site_url(self.site_url)
        self.base_folder = normalize_rel_path(base_folder)
        self.drive_name = drive_name.strip()
        self.timeout = max(5.0, float(timeout_seconds))
        self.max_retries = max(1, int(max_retries))

        self._session = requests.Session()
        self._token_lock = threading.Lock()
        self._meta_lock = threading.Lock()
        self._access_token: str | None = None
        self._token_expires_at: float = 0.0
        self._site_id: str | None = None
        self._drive_id: str | None = None
        self._folder_id_cache: dict[str, str] = {}

    def close(self) -> None:
        self._session.close()

    def full_path(self, rel_path: str = "") -> str:
        return join_rel_path(self.base_folder, rel_path)

    def display_path(self, rel_path: str = "") -> str:
        full = self.full_path(rel_path)
        site_slug = self.site_path.lstrip("/") or self.hostname
        return f"sharepoint://{site_slug}/{full}" if full else f"sharepoint://{site_slug}"

    # ---------- Auth & Core HTTP ----------

    def _get_token(self, force_refresh: bool = False) -> str:
        with self._token_lock:
            now = time.monotonic()
            if not force_refresh and self._access_token and now < self._token_expires_at:
                return self._access_token

            url = TOKEN_URL_TEMPLATE.format(tenant_id=self.tenant_id)
            try:
                resp = self._session.post(
                    url,
                    data={
                        "client_id": self.client_id,
                        "client_secret": self.client_secret,
                        "scope": "https://graph.microsoft.com/.default",
                        "grant_type": "client_credentials",
                    },
                    timeout=self.timeout,
                )
            except requests.RequestException as exc:
                raise SharePointError(f"Failed to reach Microsoft Entra token endpoint: {exc}") from exc

            if resp.status_code >= 400:
                raise SharePointAuthError(
                    f"Microsoft Entra token request failed (HTTP {resp.status_code}): {_extract_graph_error(resp)}",
                    status_code=resp.status_code,
                )

            payload = resp.json()
            token = payload.get("access_token")
            if not token:
                raise SharePointAuthError("Microsoft Entra token response missing access_token.")
            expires_in = int(payload.get("expires_in", 3600))
            self._access_token = token
            self._token_expires_at = now + max(60, expires_in - 120)
            return token

    def _request(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        data: bytes | None = None,
        headers: dict[str, str] | None = None,
        stream: bool = False,
        auth: bool = True,
    ) -> requests.Response:
        token_refreshed = False
        last_exc: Exception | None = None

        for attempt in range(1, self.max_retries + 1):
            req_headers = dict(headers or {})
            if auth:
                req_headers["Authorization"] = f"Bearer {self._get_token(force_refresh=token_refreshed)}"

            try:
                resp = self._session.request(
                    method=method,
                    url=url,
                    params=params,
                    json=json_body,
                    data=data,
                    headers=req_headers,
                    timeout=self.timeout,
                    stream=stream,
                )
            except requests.RequestException as exc:
                last_exc = exc
                if attempt >= self.max_retries:
                    raise SharePointError(f"SharePoint Graph network error ({method} {url}): {exc}") from exc
                time.sleep(min(2.0 ** (attempt - 1), 10.0))
                continue

            if resp.status_code == 401 and auth and not token_refreshed:
                resp.close()
                token_refreshed = True
                continue

            if resp.status_code in RETRYABLE_STATUSES and attempt < self.max_retries:
                retry_after = resp.headers.get("Retry-After")
                try:
                    wait_s = float(retry_after) if retry_after else float(2 ** (attempt - 1))
                except ValueError:
                    wait_s = float(2 ** (attempt - 1))
                resp.close()
                time.sleep(min(max(wait_s, 0.5), 30.0))
                continue

            if resp.status_code == 401:
                detail = _extract_graph_error(resp)
                resp.close()
                raise SharePointAuthError(f"SharePoint auth rejected (HTTP 401): {detail}", status_code=401)
            if resp.status_code == 403:
                detail = _extract_graph_error(resp)
                resp.close()
                raise SharePointPermissionError(
                    f"SharePoint access denied (HTTP 403): {detail}. "
                    "Ensure the app has required read/write permission on this site under Sites.Selected.",
                    status_code=403,
                )
            if resp.status_code == 404:
                detail = _extract_graph_error(resp)
                resp.close()
                raise SharePointNotFoundError(f"SharePoint item not found (HTTP 404): {detail}", status_code=404)
            if resp.status_code >= 400:
                detail = _extract_graph_error(resp)
                status = resp.status_code
                resp.close()
                raise SharePointError(f"SharePoint Graph error (HTTP {status}): {detail}", status_code=status)

            return resp

        raise SharePointError(f"SharePoint Graph request failed after {self.max_retries} attempts: {last_exc}")

    # ---------- Site & Drive Resolution ----------

    def _get_site_and_drive(self) -> tuple[str, str]:
        with self._meta_lock:
            if self._site_id and self._drive_id:
                return self._site_id, self._drive_id

            if self.site_path:
                site_url = f"{GRAPH_BASE}/sites/{self.hostname}:{quote(self.site_path, safe='/')}"
            else:
                site_url = f"{GRAPH_BASE}/sites/{self.hostname}"
            site_data = self._request("GET", site_url).json()
            site_id = site_data["id"]

            if self.drive_name:
                drives = self._request("GET", f"{GRAPH_BASE}/sites/{site_id}/drives").json().get("value", [])
                match = next((d for d in drives if d.get("name", "").lower() == self.drive_name.lower()), None)
                if not match:
                    available = ", ".join(d.get("name", "") for d in drives)
                    raise SharePointNotFoundError(
                        f"Drive '{self.drive_name}' not found on site '{self.site_url}' (available: {available})"
                    )
                drive_id = match["id"]
            else:
                drive_data = self._request("GET", f"{GRAPH_BASE}/sites/{site_id}/drive").json()
                drive_id = drive_data["id"]

            self._site_id = site_id
            self._drive_id = drive_id
            return site_id, drive_id

    def _item_url(self, rel_path: str, suffix: str = "") -> str:
        _, drive_id = self._get_site_and_drive()
        full = self.full_path(rel_path)
        if not full:
            return f"{GRAPH_BASE}/drives/{drive_id}/root{suffix}"
        encoded = _encode_graph_path(full)
        return f"{GRAPH_BASE}/drives/{drive_id}/root:/{encoded}:{suffix}" if suffix else f"{GRAPH_BASE}/drives/{drive_id}/root:/{encoded}"

    # ---------- Health & Inspection ----------

    def health_check(self, folder: str = "") -> dict[str, Any]:
        site_id, drive_id = self._get_site_and_drive()
        item = self._request("GET", self._item_url(folder)).json()
        return {
            "connected": True,
            "site_url": self.site_url,
            "site_id": site_id,
            "drive_id": drive_id,
            "folder": self.full_path(folder),
            "folder_id": item.get("id"),
        }

    def get_item(self, rel_path: str) -> dict[str, Any]:
        raw = self._request("GET", self._item_url(rel_path)).json()
        return self._format_item(raw, rel_path=normalize_rel_path(rel_path))

    def file_exists(self, rel_path: str) -> bool:
        try:
            item = self._request("GET", self._item_url(rel_path)).json()
            return "folder" not in item
        except SharePointNotFoundError:
            return False

    def folder_exists(self, rel_path: str) -> bool:
        try:
            item = self._request("GET", self._item_url(rel_path)).json()
            return "folder" in item
        except SharePointNotFoundError:
            return False

    def list_items(self, folder: str = "") -> list[dict[str, Any]]:
        url: str | None = self._item_url(folder, "/children")
        params: dict[str, Any] | None = {
            "$top": 200,
            "$select": "id,name,size,eTag,cTag,lastModifiedDateTime,webUrl,file,folder",
        }
        items: list[dict[str, Any]] = []
        norm_folder = normalize_rel_path(folder)
        while url:
            payload = self._request("GET", url, params=params).json()
            params = None  # @odata.nextLink already includes query parameters
            for raw in payload.get("value", []):
                name = raw.get("name", "")
                rel = join_rel_path(norm_folder, name)
                items.append(self._format_item(raw, rel_path=rel))
            url = payload.get("@odata.nextLink")
        return items

    def list_files(self, folder: str = "", exts: set[str] | None = None) -> list[dict[str, Any]]:
        allowed = {e.lower() for e in exts} if exts else None
        files = [
            it
            for it in self.list_items(folder)
            if not it["is_folder"] and (allowed is None or Path(it["name"]).suffix.lower() in allowed)
        ]
        files.sort(key=lambda x: x["name"].lower())
        return files

    @staticmethod
    def _format_item(raw: dict[str, Any], rel_path: str) -> dict[str, Any]:
        return {
            "id": raw.get("id", ""),
            "name": raw.get("name", ""),
            "path": rel_path,
            "size": int(raw.get("size", 0)),
            "eTag": raw.get("eTag") or "",
            "cTag": raw.get("cTag") or "",
            "lastModifiedDateTime": raw.get("lastModifiedDateTime") or "",
            "webUrl": raw.get("webUrl") or "",
            "is_folder": "folder" in raw,
        }

    # ---------- Folder & Collision Helpers ----------

    def ensure_folder(self, folder: str) -> str:
        norm = normalize_rel_path(folder)
        cache_key = self.full_path(norm)
        with self._meta_lock:
            cached = self._folder_id_cache.get(cache_key)
            if cached:
                return cached

        try:
            item = self._request("GET", self._item_url(norm)).json()
            folder_id = item["id"]
            with self._meta_lock:
                self._folder_id_cache[cache_key] = folder_id
            return folder_id
        except SharePointNotFoundError:
            pass

        # Create missing segments one by one under base_folder
        _, drive_id = self._get_site_and_drive()
        full_segments = [p for p in cache_key.split("/") if p]
        built = ""
        parent_id: str | None = None

        for seg in full_segments:
            built = f"{built}/{seg}" if built else seg
            try:
                existing = self._request(
                    "GET", f"{GRAPH_BASE}/drives/{drive_id}/root:/{_encode_graph_path(built)}"
                ).json()
                parent_id = existing["id"]
                continue
            except SharePointNotFoundError:
                pass

            create_url = (
                f"{GRAPH_BASE}/drives/{drive_id}/items/{parent_id}/children"
                if parent_id
                else f"{GRAPH_BASE}/drives/{drive_id}/root/children"
            )
            try:
                created = self._request(
                    "POST",
                    create_url,
                    json_body={
                        "name": seg,
                        "folder": {},
                        "@microsoft.graph.conflictBehavior": "fail",
                    },
                ).json()
                parent_id = created["id"]
            except SharePointError as exc:
                if exc.status_code == 409:
                    existing = self._request(
                        "GET", f"{GRAPH_BASE}/drives/{drive_id}/root:/{_encode_graph_path(built)}"
                    ).json()
                    parent_id = existing["id"]
                else:
                    raise

        if not parent_id:
            root = self._request("GET", f"{GRAPH_BASE}/drives/{drive_id}/root").json()
            parent_id = root["id"]

        with self._meta_lock:
            self._folder_id_cache[cache_key] = parent_id
        return parent_id

    def unique_remote_path(self, folder: str, filename: str) -> str:
        norm_folder = normalize_rel_path(folder)
        try:
            existing_names = {it["name"].lower() for it in self.list_items(norm_folder)}
        except SharePointNotFoundError:
            existing_names = set()

        candidate = filename
        if candidate.lower() in existing_names:
            stem, suffix = Path(filename).stem, Path(filename).suffix
            counter = 2
            while f"{stem} ({counter}){suffix}".lower() in existing_names:
                counter += 1
            candidate = f"{stem} ({counter}){suffix}"
        return join_rel_path(norm_folder, candidate)

    # ---------- Pull (Download) ----------

    def download_bytes(self, rel_path: str) -> bytes:
        resp = self._request("GET", self._item_url(rel_path, "/content"))
        try:
            return resp.content
        finally:
            resp.close()

    def download_to_file(self, rel_path: str, local_path: Path) -> Path:
        local_path.parent.mkdir(parents=True, exist_ok=True)
        resp = self._request("GET", self._item_url(rel_path, "/content"), stream=True)
        try:
            with local_path.open("wb") as fh:
                for chunk in resp.iter_content(chunk_size=1024 * 256):
                    if chunk:
                        fh.write(chunk)
        finally:
            resp.close()
        return local_path

    # ---------- Push (Upload / Move / Delete) ----------

    def upload_bytes(
        self,
        rel_path: str,
        data: bytes,
        content_type: str | None = None,
    ) -> dict[str, Any]:
        norm_path = normalize_rel_path(rel_path)
        parent = "/".join(norm_path.split("/")[:-1])
        if parent:
            self.ensure_folder(parent)

        ctype = content_type or mimetypes.guess_type(norm_path)[0] or "application/octet-stream"
        if len(data) <= SIMPLE_UPLOAD_LIMIT:
            raw = self._request(
                "PUT",
                self._item_url(norm_path, "/content"),
                data=data,
                headers={"Content-Type": ctype},
            ).json()
            return self._format_item(raw, rel_path=norm_path)

        return self._upload_large_bytes(norm_path, data)

    def _upload_large_bytes(self, norm_path: str, data: bytes) -> dict[str, Any]:
        session_resp = self._request(
            "POST",
            self._item_url(norm_path, "/createUploadSession"),
            json_body={"item": {"@microsoft.graph.conflictBehavior": "replace"}},
        ).json()
        upload_url = session_resp["uploadUrl"]
        total = len(data)
        offset = 0
        final_raw: dict[str, Any] = {}

        while offset < total:
            end = min(offset + CHUNK_SIZE, total)
            chunk = data[offset:end]
            resp = self._request(
                "PUT",
                upload_url,
                data=chunk,
                headers={
                    "Content-Length": str(len(chunk)),
                    "Content-Range": f"bytes {offset}-{end - 1}/{total}",
                },
                auth=False,  # Upload session URL carries its own pre-authenticated SAS token
            )
            if resp.status_code in (200, 201):
                final_raw = resp.json()
            resp.close()
            offset = end

        return self._format_item(final_raw, rel_path=norm_path)

    def upload_file(self, local_path: Path, rel_path: str, content_type: str | None = None) -> dict[str, Any]:
        return self.upload_bytes(rel_path, local_path.read_bytes(), content_type=content_type)

    def move_item(self, src_rel_path: str, dest_folder: str, new_name: str | None = None) -> dict[str, Any]:
        src_norm = normalize_rel_path(src_rel_path)
        dest_norm = normalize_rel_path(dest_folder)
        target_name = new_name or src_norm.split("/")[-1]
        dest_folder_id = self.ensure_folder(dest_norm)
        src_item = self._request("GET", self._item_url(src_norm)).json()
        _, drive_id = self._get_site_and_drive()

        updated = self._request(
            "PATCH",
            f"{GRAPH_BASE}/drives/{drive_id}/items/{src_item['id']}",
            json_body={
                "parentReference": {"id": dest_folder_id},
                "name": target_name,
            },
        ).json()
        return self._format_item(updated, rel_path=join_rel_path(dest_norm, updated.get("name", target_name)))

    def delete_item(self, rel_path: str) -> None:
        try:
            resp = self._request("DELETE", self._item_url(rel_path))
            resp.close()
        except SharePointNotFoundError:
            return


def create_sharepoint_client(config: dict[str, Any] | None = None) -> SharePointClient:
    from ocr import load_config, load_dotenv

    load_dotenv()
    sp_cfg = (config or load_config()).get("sharepoint", {})

    tenant_id = os.environ.get("SHAREPOINT_TENANT_ID", "").strip()
    client_id = os.environ.get("SHAREPOINT_CLIENT_ID", "").strip()
    client_secret = os.environ.get("SHAREPOINT_CLIENT_SECRET", "").strip()
    site_url = (os.environ.get("SHAREPOINT_SITE_URL") or str(sp_cfg.get("site_url", ""))).strip()
    base_folder = (os.environ.get("SHAREPOINT_BASE_FOLDER") or str(sp_cfg.get("base_folder", ""))).strip()
    drive_name = (os.environ.get("SHAREPOINT_DRIVE_NAME") or str(sp_cfg.get("drive_name", ""))).strip()
    timeout = float(sp_cfg.get("timeout_seconds", 30.0))
    max_retries = int(sp_cfg.get("max_retries", 3))

    return SharePointClient(
        tenant_id=tenant_id,
        client_id=client_id,
        client_secret=client_secret,
        site_url=site_url,
        base_folder=base_folder,
        drive_name=drive_name,
        timeout_seconds=timeout,
        max_retries=max_retries,
    )
