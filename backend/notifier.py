import argparse
import html
import os
import smtplib
import ssl
import sys
import time
from datetime import datetime
from email.message import EmailMessage
from email.utils import formataddr
from typing import Any

from ocr import load_config, load_dotenv


def _split_emails(raw: str) -> list[str]:
    return [addr.strip() for addr in raw.replace(";", ",").split(",") if addr.strip()]


class EmailNotifier:
    """Simple SMTP HTML completion notifier modeled after EPIC BOT alert cards."""

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        load_dotenv()
        cfg = (config or load_config()).get("notifications", {})
        self.enabled = str(os.environ.get("SMTP_ENABLED", cfg.get("enabled", True))).strip().lower() not in {
            "0",
            "false",
            "no",
            "off",
        }
        self.host = (os.environ.get("SMTP_HOST") or str(cfg.get("smtp_host", "smtp.office365.com"))).strip()
        self.port = int(os.environ.get("SMTP_PORT") or cfg.get("smtp_port", 587))
        self.from_addr = (os.environ.get("SMTP_FROM") or os.environ.get("SMTP_USERNAME") or "").strip()
        self.from_name = (os.environ.get("SMTP_FROM_NAME") or str(cfg.get("from_name", "EPIC BOT"))).strip()
        self.username = (os.environ.get("SMTP_USERNAME") or self.from_addr).strip()
        self.password = os.environ.get("SMTP_PASSWORD", "")
        self.to_addrs = _split_emails(os.environ.get("SMTP_TO") or str(cfg.get("to", "")))
        self.cc_addrs = _split_emails(os.environ.get("SMTP_CC") or str(cfg.get("cc", "")))
        self.timeout = float(cfg.get("timeout_seconds", 15))
        self.process_title = str(cfg.get("process_title", "Original BL Upload RPA Process"))

    @property
    def is_configured(self) -> bool:
        return bool(self.enabled and self.host and self.from_addr and self.username and self.password and self.to_addrs)

    def build_job_email(self, job: dict[str, Any], note: str = "") -> tuple[str, str, str]:
        status = str(job.get("status", "UNKNOWN")).upper()
        source_file = str(job.get("source_file") or "-")
        renamed_file = str(job.get("renamed_file") or "-")
        invoices = ", ".join(job.get("invoice_numbers") or []) or "-"
        epicoms_ref = str(job.get("epicoms_reference") or "")
        error_code = str(job.get("error_code") or "")
        error_msg = str(job.get("error_message") or "")
        completed_at = datetime.now().strftime("%Y-%m-%d %H:%M")

        if status == "SUCCESS":
            badge = "SUCCESS"
            accent = "#2e9e5b"
            moved_to = "Success"
            section_title = "Uploaded / Verified in ERP (1)"
            detail_col = "Details"
            status_label = "Uploaded"
            details = f"Uploaded to EpicOMS ({epicoms_ref}) and saved to Success/{renamed_file}" if epicoms_ref else f"Saved to Success/{renamed_file}"
        elif status == "SKIPPED":
            badge = "SKIPPED"
            accent = "#d98a2b"
            moved_to = "Fail"
            section_title = "Skipped — Already Exists in ERP (1)"
            detail_col = "Reason"
            status_label = "Skipped"
            details = error_msg or "Original BL already uploaded on ERP"
        else:
            badge = "FAILED"
            accent = "#d9534f"
            moved_to = "Fail"
            section_title = "Failed / Action Required (1)"
            detail_col = "Reason"
            status_label = error_code or "Failed"
            details = error_msg or f"Failed at step {job.get('current_step') or 'UNKNOWN'}"

        subject = f"{self.process_title} Completed — {badge}: {source_file}"

        plain_lines = [
            f"{self.process_title} Completed — {badge}",
            f"File Executed: {source_file}",
            f"Moved To: {moved_to} | Completed: {completed_at}",
        ]
        if note:
            plain_lines.append(f"Note: {note}")
        plain_lines.extend(
            [
                "",
                section_title,
                f"  Source File:   {source_file}",
                f"  Invoice No(s): {invoices}",
                f"  Renamed File:  {renamed_file}",
                f"  Status:        {status_label}",
                f"  {detail_col}:       {details}",
            ]
        )
        plain_body = "\n".join(plain_lines)

        esc = html.escape
        note_html = (
            f'<div style="margin-top:4px;font-size:13px;"><strong>Note:</strong> {esc(note)}</div>'
            if note
            else ""
        )
        html_body = f"""\
<!DOCTYPE html>
<html>
<body style="margin:0;padding:16px;font-family:'Segoe UI',Arial,sans-serif;font-size:13px;color:#222222;">
  <div style="max-width:860px;">
    <div style="border-left:4px solid {accent};background:#f4f5f7;padding:14px 18px;border-radius:2px;">
      <div style="font-size:16px;font-weight:700;color:{accent};margin-bottom:8px;">
        {esc(self.process_title)} Completed &mdash; {esc(badge)}
      </div>
      <div style="font-size:13px;line-height:1.6;color:#222222;">
        <div><strong>File Executed:</strong> {esc(source_file)}</div>
        <div><strong>Moved To:</strong> {esc(moved_to)} &nbsp;|&nbsp; <strong>Completed:</strong> {esc(completed_at)}</div>
        {note_html}
      </div>
    </div>

    <div style="margin-top:16px;margin-bottom:6px;font-size:13px;font-weight:700;color:{accent};">
      {esc(section_title)}
    </div>
    <table style="width:100%;border-collapse:collapse;font-size:13px;border:1px solid #d0d5dd;">
      <thead>
        <tr style="background:#eef1f4;text-align:left;">
          <th style="padding:8px 10px;border:1px solid #d0d5dd;">Source File</th>
          <th style="padding:8px 10px;border:1px solid #d0d5dd;">Invoice</th>
          <th style="padding:8px 10px;border:1px solid #d0d5dd;">Renamed File</th>
          <th style="padding:8px 10px;border:1px solid #d0d5dd;">Status</th>
          <th style="padding:8px 10px;border:1px solid #d0d5dd;">{esc(detail_col)}</th>
        </tr>
      </thead>
      <tbody>
        <tr>
          <td style="padding:8px 10px;border:1px solid #d0d5dd;">{esc(source_file)}</td>
          <td style="padding:8px 10px;border:1px solid #d0d5dd;">{esc(invoices)}</td>
          <td style="padding:8px 10px;border:1px solid #d0d5dd;">{esc(renamed_file)}</td>
          <td style="padding:8px 10px;border:1px solid #d0d5dd;font-weight:600;color:{accent};">{esc(status_label)}</td>
          <td style="padding:8px 10px;border:1px solid #d0d5dd;">{esc(details)}</td>
        </tr>
      </tbody>
    </table>
  </div>
</body>
</html>"""
        return subject, plain_body, html_body

    def send_email(
        self,
        subject: str,
        plain_body: str,
        html_body: str,
        to_addrs: list[str] | None = None,
    ) -> list[str]:
        recipients = to_addrs if to_addrs is not None else self.to_addrs
        if not self.enabled:
            raise RuntimeError("Email notifications are disabled (SMTP_ENABLED=false).")
        if not self.host or not self.from_addr or not self.username or not self.password:
            raise ValueError("SMTP credentials incomplete. Set SMTP_HOST, SMTP_FROM, SMTP_USERNAME, and SMTP_PASSWORD in .env.")
        if not recipients:
            raise ValueError("No email recipients configured. Set SMTP_TO in .env or notifications.to in Config/config.json.")

        msg = EmailMessage()
        msg["Subject"] = subject
        msg["From"] = formataddr((self.from_name, self.from_addr)) if self.from_name else self.from_addr
        msg["To"] = ", ".join(recipients)
        if self.cc_addrs:
            msg["Cc"] = ", ".join(self.cc_addrs)
        msg.set_content(plain_body)
        msg.add_alternative(html_body, subtype="html")

        all_rcpts = list(dict.fromkeys(recipients + self.cc_addrs))
        context = ssl.create_default_context()

        for attempt in range(1, 3):
            try:
                if self.port == 465:
                    with smtplib.SMTP_SSL(self.host, self.port, timeout=self.timeout, context=context) as server:
                        server.login(self.username, self.password)
                        server.send_message(msg, from_addr=self.from_addr, to_addrs=all_rcpts)
                else:
                    with smtplib.SMTP(self.host, self.port, timeout=self.timeout) as server:
                        server.ehlo()
                        server.starttls(context=context)
                        server.ehlo()
                        server.login(self.username, self.password)
                        server.send_message(msg, from_addr=self.from_addr, to_addrs=all_rcpts)
                return all_rcpts
            except smtplib.SMTPAuthenticationError:
                raise
            except (smtplib.SMTPException, OSError):
                if attempt >= 2:
                    raise
                time.sleep(2.0)

        return all_rcpts

    def notify_job(self, job: dict[str, Any], note: str = "") -> list[str]:
        subject, plain_body, html_body = self.build_job_email(job, note=note)
        return self.send_email(subject, plain_body, html_body)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Send a test Original BL completion notification email via SMTP.")
    parser.add_argument("--to", default=None, help="Override recipient email(s), comma-separated")
    parser.add_argument("--status", choices=["SUCCESS", "FAIL", "SKIPPED"], default="SUCCESS", help="Sample status to render")
    args = parser.parse_args(argv)

    notifier = EmailNotifier()
    sample_job = {
        "source_file": "TEST_BL_2026_12_31.pdf",
        "invoice_numbers": ["G2350UQ26TOR4308"],
        "renamed_file": "BL-G2350UQ26TOR4308.pdf" if args.status == "SUCCESS" else None,
        "status": args.status,
        "current_step": "EPICOM_INJECTED" if args.status == "SUCCESS" else "EPICOM_FAILED",
        "epicoms_reference": "RPA-G2350UQ26TOR4308-TEST" if args.status == "SUCCESS" else "",
        "error_code": "" if args.status == "SUCCESS" else ("ERP_BL_ALREADY_UPLOADED" if args.status == "SKIPPED" else "ERP_INVOICE_NOT_FOUND"),
        "error_message": "" if args.status == "SUCCESS" else ("Original BL already uploaded on ERP; skipped per policy." if args.status == "SKIPPED" else "Invoice not found in ERP portal."),
    }
    recipients = _split_emails(args.to) if args.to else None
    try:
        subject, plain_body, html_body = notifier.build_job_email(sample_job, note="Test completion alert (sample data)")
        sent_to = notifier.send_email(subject, plain_body, html_body, to_addrs=recipients)
    except Exception as exc:
        print(f"SMTP test failed: {exc}", file=sys.stderr)
        return 1

    print(f"Test email sent successfully to {', '.join(sent_to)} via {notifier.host}:{notifier.port}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
