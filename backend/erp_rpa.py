import argparse
import json
import os
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urljoin

from ocr import load_config, load_dotenv, resolve_project_path

StepCallback = Callable[[str, str, dict[str, Any]], None]

SERVER_ERROR_MARKERS = (
    "server error in '/",
    "runtime error",
    "service unavailable",
    "502 bad gateway",
    "503 service unavailable",
    "504 gateway timeout",
    "error in operation",
)


class RPAError(RuntimeError):
    """Base error for ERP browser automation failures (defaults to retryable Technical error)."""

    error_type = "Technical"
    error_code = "ERP_RPA_ERROR"
    retryable = True

    def __init__(self, message: str, step: str, screenshot_path: str | None = None) -> None:
        super().__init__(message)
        self.step = step
        self.screenshot_path = screenshot_path


class PortalUnavailableError(RPAError):
    """ERP URL unreachable, DNS/TLS/network error, or HTTP 4xx/5xx server outage (retryable Technical)."""

    error_type = "Technical"
    error_code = "ERP_PORTAL_UNAVAILABLE"
    retryable = True


class SessionExpiredError(RPAError):
    """ERP session timed out mid-operation and redirected back to login (retryable Technical)."""

    error_type = "Technical"
    error_code = "ERP_SESSION_EXPIRED"
    retryable = True


class AlreadyLoggedInError(RPAError):
    """ERP portal rejected login because this account already has an active session elsewhere (retryable Technical)."""

    error_type = "Technical"
    error_code = "ERP_ALREADY_LOGGED_IN"
    retryable = True


class LoginRejectedError(RPAError):
    """ERP credentials rejected (e.g. OCSF 5102); never auto-retry to avoid locking the service account."""

    error_type = "Technical"
    error_code = "ERP_LOGIN_REJECTED"
    retryable = False


class InvoiceNotFoundError(RPAError):
    """Searched invoice does not exist in the ERP portal (Data exception — human in loop)."""

    error_type = "Data"
    error_code = "ERP_INVOICE_NOT_FOUND"
    retryable = False


class AmbiguousInvoiceError(RPAError):
    """Multiple exact invoice rows matched search; aborting to prevent uploading to wrong record (Data)."""

    error_type = "Data"
    error_code = "ERP_INVOICE_AMBIGUOUS"
    retryable = False


class InvoiceMismatchError(RPAError):
    """Loaded ERP record does not match the searched invoice number (Data exception — abort before upload)."""

    error_type = "Data"
    error_code = "ERP_INVOICE_MISMATCH"
    retryable = False


class BLAlreadyUploadedError(RPAError):
    """Original BL attachment already exists on this invoice and on_existing_bl='fail' (Data — human in loop)."""

    error_type = "Data"
    error_code = "ERP_BL_ALREADY_UPLOADED"
    retryable = False


class SaveRejectedError(RPAError):
    """ERP rejected the Save submission via validation dialog or error page (Data/Technical)."""

    error_type = "Technical"
    error_code = "ERP_SAVE_REJECTED"
    retryable = False


def _safe_screenshot(page, screenshots_dir: Path, prefix: str, label: str) -> str | None:
    try:
        screenshots_dir.mkdir(parents=True, exist_ok=True)
        safe_label = re.sub(r"[^A-Za-z0-9._-]+", "_", label).strip("_") or "unknown"
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        out = screenshots_dir / f"{prefix}_{safe_label}_{stamp}.png"
        page.screenshot(path=str(out), full_page=True)
        return str(out)
    except Exception:
        return None


def _wait_until_browser_closed(page) -> None:
    print("Browser kept open for verification. Close the Edge window when done.", flush=True)
    while not page.is_closed():
        try:
            page.wait_for_timeout(500)
        except Exception:
            break


class ERPPortalSession:
    """Reusable single-browser Playwright session with comprehensive ERP exception guards."""

    def __init__(self, config: dict[str, Any] | None = None, headless: bool | None = None) -> None:
        load_dotenv()
        self.config = config or load_config()
        self.rpa_cfg = self.config.get("epicoms", {}).get("rpa", {})
        self.selectors = self.rpa_cfg.get("selectors", {})
        self.portal_url = (os.environ.get("ERP_PORTAL_URL") or str(self.rpa_cfg.get("portal_url", ""))).strip()
        self.section_url = (os.environ.get("ERP_SECTION_URL") or str(self.rpa_cfg.get("section_url", ""))).strip()
        self.section_page = str(self.rpa_cfg.get("section_page", "")).strip()
        self.browser_channel = str(self.rpa_cfg.get("browser_channel", "msedge")).strip() or None
        self.headless = bool(self.rpa_cfg.get("headless", True)) if headless is None else headless
        self.timeout_ms = int(self.rpa_cfg.get("timeout_ms", 20000))
        self.on_existing_bl = str(self.rpa_cfg.get("on_existing_bl", "fail")).strip().lower()
        self.screenshots_dir = resolve_project_path(str(self.rpa_cfg.get("screenshots_dir", "Logs/rpa_screenshots")))

        self._pw = None
        self._browser = None
        self._context = None
        self._page = None
        self._dialogs: list[str] = []

    @property
    def is_open(self) -> bool:
        return self._page is not None and not self._page.is_closed()

    def _credentials(self) -> tuple[str, str]:
        if not self.portal_url:
            raise ValueError("ERP portal_url is empty. Set ERP_PORTAL_URL in .env or epicoms.rpa.portal_url in Config/config.json.")
        username = os.environ.get(str(self.rpa_cfg.get("username_env_var", "ERP_USERNAME")), "").strip()
        password = os.environ.get(str(self.rpa_cfg.get("password_env_var", "ERP_PASSWORD")), "")
        if not username or not password:
            raise ValueError("ERP credentials missing. Set ERP_USERNAME and ERP_PASSWORD in .env or Key Vault.")
        return username, password

    def close(self) -> None:
        for obj in (self._context, self._browser, self._pw):
            if obj is not None:
                try:
                    obj.stop() if obj is self._pw else obj.close()
                except Exception:
                    pass
        self._page = None
        self._context = None
        self._browser = None
        self._pw = None

    def _goto_checked(self, url: str, step: str, label: str) -> None:
        page = self._page
        try:
            resp = page.goto(url, wait_until="networkidle")
        except Exception as exc:
            shot = _safe_screenshot(page, self.screenshots_dir, "url_unavailable", label)
            raise PortalUnavailableError(f"ERP URL unavailable ({url}): {exc}", step=step, screenshot_path=shot) from exc

        if resp is not None and resp.status >= 400:
            shot = _safe_screenshot(page, self.screenshots_dir, f"http_{resp.status}", label)
            raise PortalUnavailableError(
                f"ERP URL returned HTTP {resp.status}: {url}", step=step, screenshot_path=shot
            )

        body_lower = " ".join(page.locator("body").inner_text().split()).lower()
        if any(m in body_lower for m in SERVER_ERROR_MARKERS) and "AppUserLogInStatus" not in page.url:
            shot = _safe_screenshot(page, self.screenshots_dir, "server_error", label)
            raise PortalUnavailableError(
                f"ERP portal returned server error page at {page.url}: {body_lower[:180]}",
                step=step,
                screenshot_path=shot,
            )

    def _is_logged_in(self) -> bool:
        if not self.is_open:
            return False
        url = self._page.url
        if not url or url == "about:blank" or "AppUserLogInStatus" in url:
            return False
        # If login input is visible on screen, session was redirected back to login
        user_sel = str(self.selectors.get("username_input", "")).strip()
        if user_sel:
            try:
                if self._page.locator(user_sel).first.is_visible():
                    return False
            except Exception:
                pass
        logged_in_sel = str(self.selectors.get("logged_in_indicator", "")).strip()
        if logged_in_sel:
            try:
                return self._page.locator(logged_in_sel).first.is_visible()
            except Exception:
                return False
        return True

    def _assert_session_alive(self, step: str, label: str) -> None:
        if not self._is_logged_in():
            shot = _safe_screenshot(self._page, self.screenshots_dir, "session_expired", label)
            raise SessionExpiredError(
                f"ERP session expired or redirected to login during {step} (url={self._page.url}).",
                step=step,
                screenshot_path=shot,
            )

    def _detect_existing_bl(self, page) -> str | None:
        """Detect whether Original BL already has an uploaded attachment on the loaded invoice."""
        ind_sel = str(self.selectors.get("existing_bl_indicator", "")).strip()
        if ind_sel:
            loc = page.locator(ind_sel).first
            try:
                if loc.is_visible():
                    txt = loc.inner_text().strip()
                    if txt and "no file" not in txt.lower():
                        return txt
            except Exception:
                pass

        # Inspect OCSF Original BL Download button (#MainContent_EditAttach5) & surrounding container
        dl_sel = str(self.selectors.get("download_bl_button", "")).strip()
        if dl_sel and page.locator(dl_sel).count() > 0:
            try:
                info = page.locator(dl_sel).first.evaluate(
                    """e => {
                        const cls = (e.className || '').toLowerCase();
                        const disabled = e.hasAttribute('disabled') || cls.includes('disabled') || cls.includes('aspnetdisabled');
                        const style = window.getComputedStyle(e);
                        const hidden = style.display === 'none' || style.visibility === 'hidden';
                        const title = (e.getAttribute('title') || e.getAttribute('data-filename') || '').trim();
                        const text = (e.innerText || '').trim();
                        const container = e.closest('div, td');
                        const containerText = container ? container.innerText : '';
                        const pdfMatch = containerText.match(/[\\w\\-. ]+\\.pdf/i);
                        return { disabled, hidden, title, text, pdfName: pdfMatch ? pdfMatch[0].trim() : '' };
                    }"""
                )
                if not info["hidden"] and not info["disabled"]:
                    if info["pdfName"]:
                        return info["pdfName"]
                    if info["title"] and ".pdf" in info["title"].lower():
                        return info["title"]
            except Exception:
                pass
        return None

    def ensure_logged_in(self, label: str, notify: StepCallback | None = None) -> None:
        if self._is_logged_in():
            if notify:
                notify("RPA_LOGIN", "Already logged into ERP portal; reusing active session", {"reused_session": True})
            return

        username, password = self._credentials()
        if not self.is_open:
            self.close()
            from playwright.sync_api import sync_playwright

            self._pw = sync_playwright().start()
            launch_kwargs: dict[str, Any] = {"headless": self.headless}
            if self.browser_channel:
                launch_kwargs["channel"] = self.browser_channel
            self._browser = self._pw.chromium.launch(**launch_kwargs)
            self._context = self._browser.new_context(viewport={"width": 1366, "height": 900})
            self._context.set_default_timeout(self.timeout_ms)
            self._page = self._context.new_page()

            def _on_dialog(dialog) -> None:
                self._dialogs.append(dialog.message)
                try:
                    dialog.accept()
                except Exception:
                    pass

            self._page.on("dialog", _on_dialog)

        if notify:
            notify("RPA_LOGIN", f"Opening ERP portal and signing in as '{username}'", {"portal_url": self.portal_url})

        page = self._page
        self._goto_checked(self.portal_url, step="RPA_LOGIN", label=label)

        # Handle case where navigating to portal_url already landed inside an authenticated session
        if self._is_logged_in():
            if notify:
                notify("RPA_LOGIN", "Portal session already authenticated; skipping login form", {"reused_session": True})
            return

        page.locator(self.selectors["username_input"]).first.fill(username)
        page.locator(self.selectors["password_input"]).first.fill(password)

        site_sel = str(self.selectors.get("site_select", "")).strip()
        site_val = str(self.selectors.get("site_value", "")).strip()
        if site_sel and site_val:
            page.locator(site_sel).first.select_option(site_val)

        page.locator(self.selectors["login_button"]).first.click()
        page.wait_for_load_state("networkidle")

        err_sel = str(self.selectors.get("login_error_indicator", "")).strip()
        if (err_sel and page.locator(err_sel).count() > 0) or "AppUserLogInStatus" in page.url:
            err_text = " ".join(page.locator("body").inner_text().split())[:240]
            lower_err = err_text.lower()
            shot = _safe_screenshot(page, self.screenshots_dir, "login_failed", label)
            if any(k in lower_err for k in ("already log", "already sign", "active session", "multiple login")):
                raise AlreadyLoggedInError(
                    f"ERP account already logged in elsewhere: {err_text}", step="RPA_LOGIN", screenshot_path=shot
                )
            raise LoginRejectedError(f"ERP login rejected: {err_text}", step="RPA_LOGIN", screenshot_path=shot)

        logged_in_sel = str(self.selectors.get("logged_in_indicator", "")).strip()
        if logged_in_sel:
            page.locator(logged_in_sel).first.wait_for(state="visible")

    def open_edit_section(self, label: str = "section", notify: StepCallback | None = None) -> None:
        page = self._page
        edit_btn = str(self.selectors.get("edit_button", "")).strip()
        already_on_section = bool(self.section_page and self.section_page.lower() in page.url.lower())

        # Skip redundant page.goto when looping on the same section and Edit is already visible
        need_nav = not (already_on_section and edit_btn and page.locator(edit_btn).first.is_visible())
        if need_nav:
            if self.section_url:
                self._goto_checked(self.section_url, step="RPA_NAVIGATE_SECTION", label=label)
            elif self.section_page:
                # Resolve relative page against live URL to preserve ASP.NET cookieless (S(...)) session token
                self._goto_checked(urljoin(page.url, self.section_page), step="RPA_NAVIGATE_SECTION", label=label)
            elif str(self.selectors.get("section_nav_link", "")).strip():
                page.locator(self.selectors["section_nav_link"]).first.click()
                page.wait_for_load_state("networkidle")

        self._assert_session_alive("RPA_NAVIGATE_SECTION", label)

        if notify:
            action = "Opening Edit search screen" if not need_nav else f"Navigating to {self.section_page or self.section_url or 'ERP section'} -> Edit"
            notify("RPA_NAVIGATE_SECTION", action, {"section_url": page.url, "reused_page": not need_nav})

        if edit_btn:
            page.locator(edit_btn).first.click()
            page.wait_for_load_state("networkidle")
            self._assert_session_alive("RPA_NAVIGATE_SECTION", label)
            search_sel = str(self.selectors.get("invoice_search_input", "")).strip()
            if search_sel:
                page.locator(search_sel).first.wait_for(state="visible")

    def upload_bl(
        self,
        pdf_path: Path,
        invoice_number: str,
        dry_run: bool | None = None,
        on_existing_bl: str | None = None,
        capture_success_screenshot: bool = False,
        keep_open: bool = False,
        on_step: StepCallback | None = None,
    ) -> dict[str, Any]:
        if not pdf_path.is_file():
            raise FileNotFoundError(f"BL PDF not found: {pdf_path}")
        invoice_clean = invoice_number.strip()
        if not invoice_clean:
            raise ValueError("invoice_number cannot be empty.")

        use_dry_run = bool(self.rpa_cfg.get("dry_run", False)) if dry_run is None else dry_run
        existing_policy = (on_existing_bl or self.on_existing_bl or "fail").strip().lower()
        save_shot_cfg = bool(self.rpa_cfg.get("capture_save_screenshot", True))
        from playwright.sync_api import TimeoutError as PlaywrightTimeoutError

        current_step = "RPA_LOGIN"
        self._dialogs = []
        try:
            self.ensure_logged_in(invoice_clean, notify=on_step)

            current_step = "RPA_NAVIGATE_SECTION"
            self.open_edit_section(label=invoice_clean, notify=on_step)

            current_step = "RPA_SEARCH_INVOICE"
            if on_step:
                on_step(current_step, f"Searching ERP portal for invoice '{invoice_clean}'", {"invoice_number": invoice_clean})
            page = self._page
            search_by_sel = str(self.selectors.get("search_by_select", "")).strip()
            search_by_val = str(self.selectors.get("search_by_value", "")).strip()
            if search_by_sel and search_by_val:
                page.locator(search_by_sel).first.select_option(search_by_val)

            search_box = page.locator(self.selectors["invoice_search_input"]).first
            search_box.wait_for(state="visible")
            search_box.fill(invoice_clean)
            search_btn = str(self.selectors.get("search_button", "")).strip()
            if search_btn:
                page.locator(search_btn).first.click()
            else:
                search_box.press("Enter")
            page.wait_for_load_state("networkidle")
            self._assert_session_alive(current_step, invoice_clean)

            # Fast fail when OCSF explicitly reports 0 records found
            body_text = " ".join(page.locator("body").inner_text().split())
            if "0 record(s) found" in body_text.lower() or "no record" in body_text.lower():
                shot = _safe_screenshot(page, self.screenshots_dir, "not_found", invoice_clean)
                raise InvoiceNotFoundError(
                    f"Invoice '{invoice_clean}' not found in ERP portal (0 records).",
                    step=current_step,
                    screenshot_path=shot,
                )

            row_tpl = str(self.selectors.get("result_row_template", "tr:has-text('{invoice_number}')"))
            rows_locator = page.locator(row_tpl.format(invoice_number=invoice_clean))
            try:
                rows_locator.first.wait_for(state="visible", timeout=min(self.timeout_ms, 5000))
            except PlaywrightTimeoutError as exc:
                shot = _safe_screenshot(page, self.screenshots_dir, "not_found", invoice_clean)
                raise InvoiceNotFoundError(
                    f"Invoice '{invoice_clean}' not found in ERP portal.",
                    step=current_step,
                    screenshot_path=shot,
                ) from exc

            # Disambiguate when substring match returns >1 row by checking exact cell equality
            match_count = rows_locator.count()
            row_locator = rows_locator.first
            if match_count > 1:
                exact_indices = []
                for idx in range(match_count):
                    cells = [c.strip().lower() for c in rows_locator.nth(idx).locator("td").all_inner_texts()]
                    if invoice_clean.lower() in cells:
                        exact_indices.append(idx)
                if len(exact_indices) == 1:
                    row_locator = rows_locator.nth(exact_indices[0])
                else:
                    shot = _safe_screenshot(page, self.screenshots_dir, "ambiguous", invoice_clean)
                    raise AmbiguousInvoiceError(
                        f"Multiple records ({match_count}) matched invoice '{invoice_clean}'; manual selection required.",
                        step=current_step,
                        screenshot_path=shot,
                    )

            current_step = "RPA_UPLOAD_BL"
            if on_step:
                on_step(
                    current_step,
                    f"Selecting invoice '{invoice_clean}' and attaching '{pdf_path.name}' (dry_run={use_dry_run})",
                    {"pdf_file": pdf_path.name, "dry_run": use_dry_run},
                )

            upload_trigger = str(self.selectors.get("upload_trigger", "")).strip()
            if upload_trigger:
                row_trigger = row_locator.locator(upload_trigger)
                if row_trigger.count() > 0:
                    row_trigger.first.click()
                else:
                    page.locator(upload_trigger).first.click()
                page.wait_for_load_state("networkidle")
                self._assert_session_alive(current_step, invoice_clean)

            loaded_inv_sel = str(self.selectors.get("loaded_invoice_input", "")).strip()
            if loaded_inv_sel:
                loaded_box = page.locator(loaded_inv_sel).first
                loaded_box.wait_for(state="visible")
                loaded_val = loaded_box.input_value().strip()
                if loaded_val.lower() != invoice_clean.lower():
                    shot = _safe_screenshot(page, self.screenshots_dir, "mismatch", invoice_clean)
                    raise InvoiceMismatchError(
                        f"Loaded invoice '{loaded_val}' does not match expected '{invoice_clean}'.",
                        step=current_step,
                        screenshot_path=shot,
                    )

            # Check if an Original BL file is already uploaded on this invoice
            existing_bl = self._detect_existing_bl(page)
            if existing_bl and existing_policy != "overwrite":
                shot = _safe_screenshot(page, self.screenshots_dir, "already_uploaded", invoice_clean)
                if existing_policy == "skip":
                    return {
                        "status": "skipped_already_uploaded",
                        "reference_id": f"RPA-EXISTING-{invoice_clean}",
                        "invoice_number": invoice_clean,
                        "pdf_file": pdf_path.name,
                        "existing_bl": existing_bl,
                        "portal_url": self.portal_url,
                        "dry_run": use_dry_run,
                        "dialog_messages": list(self._dialogs),
                        "screenshot_path": shot,
                    }
                raise BLAlreadyUploadedError(
                    f"Original BL already uploaded on invoice '{invoice_clean}' ({existing_bl}); set on_existing_bl='overwrite' or intervene to replace.",
                    step=current_step,
                    screenshot_path=shot,
                )

            file_sel = self.selectors["file_input"]
            target_file_input = page.locator(file_sel).first
            target_file_input.scroll_into_view_if_needed()
            target_file_input.set_input_files(str(pdf_path.resolve()))

            if not use_dry_run:
                current_step = "RPA_SAVE_BL"
                submit_btn = str(self.selectors.get("submit_upload_button", "")).strip()
                if submit_btn:
                    if on_step:
                        on_step(current_step, f"Saving '{pdf_path.name}' on invoice '{invoice_clean}'", {"selector": submit_btn})
                    btn = page.locator(submit_btn).first
                    btn.scroll_into_view_if_needed()
                    btn.click()
                    page.wait_for_load_state("networkidle")
                    page.wait_for_timeout(600)

                self._assert_session_alive(current_step, invoice_clean)

                err_sel = str(self.selectors.get("save_error_indicator", "")).strip()
                page_text = " ".join(page.locator("body").inner_text().split())
                if "error in operation" in page_text.lower() or (err_sel and page.locator(err_sel).first.is_visible()):
                    shot = _safe_screenshot(page, self.screenshots_dir, "save_error", invoice_clean)
                    raise SaveRejectedError(f"ERP Save returned error: {page_text[:220]}", step=current_step, screenshot_path=shot)

                bad_dialog = next(
                    (
                        d
                        for d in self._dialogs
                        if any(w in d.lower() for w in ("error", "failed", "invalid", "mandatory", "required", "cannot", "not allowed"))
                    ),
                    None,
                )
                if bad_dialog:
                    shot = _safe_screenshot(page, self.screenshots_dir, "save_dialog_error", invoice_clean)
                    raise SaveRejectedError(f"ERP Save rejected via dialog: {bad_dialog}", step=current_step, screenshot_path=shot)

                success_sel = str(self.selectors.get("success_indicator", "")).strip()
                if success_sel:
                    page.locator(success_sel).first.wait_for(state="visible")

            success_shot = (
                _safe_screenshot(page, self.screenshots_dir, "dry_run" if use_dry_run else "saved", invoice_clean)
                if (capture_success_screenshot or use_dry_run or save_shot_cfg)
                else None
            )
            stamp = datetime.now().strftime("%Y%m%d%H%M%S")
            result = {
                "status": "file_selected_dry_run" if use_dry_run else "uploaded",
                "reference_id": f"RPA-{'DRY-' if use_dry_run else ''}{invoice_clean}-{stamp}",
                "invoice_number": invoice_clean,
                "pdf_file": pdf_path.name,
                "portal_url": self.portal_url,
                "dry_run": use_dry_run,
                "dialog_messages": list(self._dialogs),
                "screenshot_path": success_shot,
            }
            if keep_open and not self.headless:
                _wait_until_browser_closed(page)
            return result
        except RPAError:
            raise
        except Exception as exc:
            shot = _safe_screenshot(self._page, self.screenshots_dir, "error", invoice_clean) if self.is_open else None
            raise RPAError(f"{current_step} failed: {exc}", step=current_step, screenshot_path=shot) from exc


def test_erp_login(
    config: dict[str, Any] | None = None,
    headless: bool = False,
    open_edit: bool = False,
    hold_seconds: float = 0.0,
    keep_open: bool = False,
) -> dict[str, Any]:
    session = ERPPortalSession(config=config, headless=headless)
    try:
        username, _ = session._credentials()
        session.ensure_logged_in(username, notify=lambda s, m, _: print(f"[{s}] {m}", flush=True))
        if open_edit:
            session.open_edit_section(label=username, notify=lambda s, m, _: print(f"[{s}] {m}", flush=True))
        shot = _safe_screenshot(session._page, session.screenshots_dir, "edit_screen" if open_edit else "login_ok", username)
        result = {
            "status": "edit_ready" if open_edit else "logged_in",
            "url": session._page.url,
            "title": session._page.title(),
            "screenshot_path": shot,
        }
        if keep_open and not headless:
            _wait_until_browser_closed(session._page)
        elif hold_seconds > 0:
            session._page.wait_for_timeout(int(hold_seconds * 1000))
        return result
    finally:
        session.close()


def upload_bl_via_rpa(
    pdf_path: Path,
    invoice_number: str,
    config: dict[str, Any] | None = None,
    headless: bool | None = None,
    dry_run: bool | None = None,
    on_existing_bl: str | None = None,
    keep_open: bool = False,
    capture_success_screenshot: bool = False,
    on_step: StepCallback | None = None,
) -> dict[str, Any]:
    session = ERPPortalSession(config=config, headless=headless)
    try:
        return session.upload_bl(
            pdf_path=pdf_path,
            invoice_number=invoice_number,
            dry_run=dry_run,
            on_existing_bl=on_existing_bl,
            capture_success_screenshot=capture_success_screenshot,
            keep_open=keep_open,
            on_step=on_step,
        )
    finally:
        session.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="RPA bot: login to ERP portal, navigate to section, search invoice number, and upload BL PDF."
    )
    parser.add_argument("--login-only", action="store_true", help="Only open the ERP portal and test login")
    parser.add_argument("--open-edit", action="store_true", help="Login, go to Export Invoice Register, and open Edit search")
    parser.add_argument("--hold", type=float, default=0.0, help="Seconds to keep browser open after --login-only/--open-edit")
    parser.add_argument("--invoice", help="Invoice number to search in the ERP portal")
    parser.add_argument("--pdf", type=Path, help="Path to the renamed BL PDF file (defaults to pipeline_output/success/BL-<invoice>.pdf)")
    parser.add_argument("--dry-run", action="store_true", help="Attach the BL PDF without clicking Save")
    parser.add_argument("--save", action="store_true", help="Click Save on the ERP portal (overrides config dry_run)")
    parser.add_argument("--on-existing-bl", choices=["fail", "skip", "overwrite"], default=None, help="Policy if Original BL is already uploaded")
    parser.add_argument("--headed", action="store_true", help="Show browser window (useful for selector tuning)")
    parser.add_argument("--keep-open", action="store_true", help="Keep Edge browser open until you manually close it")
    parser.add_argument("--capture-success", action="store_true", help="Save confirmation screenshot on success")
    args = parser.parse_args(argv)

    def log_step(step: str, msg: str, _meta: dict[str, Any]) -> None:
        print(f"[{step}] {msg}", flush=True)

    try:
        if args.login_only or args.open_edit:
            result = test_erp_login(
                headless=(not args.headed and not args.keep_open),
                open_edit=args.open_edit,
                hold_seconds=args.hold,
                keep_open=args.keep_open,
            )
        else:
            if not args.invoice:
                parser.error("--invoice is required unless --login-only or --open-edit is set.")
            pdf_path = args.pdf
            if pdf_path is None:
                cfg = load_config()
                success_dir = resolve_project_path(cfg.get("paths", {}).get("success_dir", "pipeline_output/success"))
                prefix = str(cfg.get("pipeline", {}).get("filename_prefix", "BL-"))
                pdf_path = success_dir / f"{prefix}{args.invoice.strip()}.pdf"
            dry_run_flag = True if args.dry_run else (False if args.save else None)
            result = upload_bl_via_rpa(
                pdf_path=pdf_path,
                invoice_number=args.invoice,
                headless=(False if (args.headed or args.keep_open) else None),
                dry_run=dry_run_flag,
                on_existing_bl=args.on_existing_bl,
                keep_open=args.keep_open,
                capture_success_screenshot=args.capture_success,
                on_step=log_step,
            )
    except Exception as exc:
        shot = getattr(exc, "screenshot_path", None)
        code = getattr(exc, "error_code", "ERROR")
        print(f"[{code}] {exc}", file=sys.stderr)
        if shot:
            print(f"Failure screenshot: {shot}", file=sys.stderr)
        return 1

    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
