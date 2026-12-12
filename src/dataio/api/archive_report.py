"""
Lists dataset archive copies older than a cut-off, so they can be reviewed for removal.

A dataset replace copies the old files to archive/filestore/<version>/<dataset_id>/<stamp>/
and keeps them for a month. This report is read-only: it never deletes anything.
"""

from __future__ import annotations

import argparse
import html
import re
import sys
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

from dataio.api.services.filestore_service import FilestoreService

if TYPE_CHECKING:
    from dataio.api.services.email_service import EmailService

STAMP_FORMAT = "%Y%m%dT%H%M%SZ"
# strptime accepts unpadded fields, so check the fixed width first.
STAMP_PATTERN = re.compile(r"[0-9]{8}T[0-9]{6}Z")


def parse_stamp(stamp: str) -> datetime | None:
    if not STAMP_PATTERN.fullmatch(stamp):
        return None
    try:
        return datetime.strptime(stamp, STAMP_FORMAT).replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def format_size(size: int) -> str:
    for unit in ("B", "KB", "MB"):
        if size < 1024:
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} GB"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="archive-report",
        description=(
            "List dataset archive copies older than a cut-off. Read-only: nothing is deleted."
        ),
    )
    parser.add_argument(
        "--older-than-days",
        type=int,
        default=30,
        help="Only list archives at least this many days old (default: 30).",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="List every archive, whatever its age.",
    )
    parser.add_argument(
        "--email",
        metavar="ADDRESS",
        help="Also email the report to this address (for the monthly cron job).",
    )
    return parser


def main(argv: list[str] | None = None, filestore: FilestoreService | None = None,
         now: datetime | None = None, email_service: EmailService | None = None) -> int:
    args = build_parser().parse_args(argv)
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(days=args.older_than_days)
    archives, unrecognised = (filestore or FilestoreService()).list_archives()

    rows = []
    for archive in archives:
        archived_on = parse_stamp(archive["stamp"])
        # An unreadable stamp is always listed: its age can't be known.
        if args.all or archived_on is None or archived_on <= cutoff:
            rows.append((archive, archived_on))

    scope = "all archives" if args.all else f"archives at least {args.older_than_days} days old"
    lines = [f"Dataset archive copies: {scope} ({len(rows)} of {len(archives)})"]
    if rows:
        header = f"{'Dataset':<16}{'Version':<14}{'Archived on':<13}{'Age':>9}{'Files':>7}{'Size':>11}  Folder"
        lines.append(header)
        for archive, archived_on in rows:
            date = archived_on.strftime("%Y-%m-%d") if archived_on else "unknown"
            age = f"{(now - archived_on).days} days" if archived_on else "?"
            lines.append(
                f"{archive['dataset_id']:<16}{archive['version_type']:<14}{date:<13}{age:>9}"
                f"{archive['files']:>7}{format_size(archive['size']):>11}  {archive['prefix']}/"
            )
        lines.append(f"Total: {sum(a['files'] for a, _ in rows)} files, "
                     f"{format_size(sum(a['size'] for a, _ in rows))}")
    if unrecognised:
        lines.append(f"\n{len(unrecognised)} file(s) under archive/filestore/ don't match "
                     "archive/filestore/<version>/<dataset_id>/<stamp>/<file>:")
        for key in unrecognised:
            lines.append(f"  {key}")
    lines.append("\nRead-only: nothing was deleted.")
    report = "\n".join(lines)
    print(report)

    if args.email:
        if args.all:
            scope_title, empty_text = "All archive copies", "No archive copies found."
        else:
            scope_title = f"Archive copies at least {args.older_than_days} days old"
            empty_text = f"No archive copies at least {args.older_than_days} days old."
        html_body = render_html(rows, unrecognised, now, scope_title, empty_text)
        return send_report(args.email, report, html_body, len(rows), len(unrecognised), now,
                           email_service)
    return 0


# Email styles follow the other DataIO emails in services/email_service.py: inline styles
# and tables only, so the layout holds in Gmail and Outlook.
_FONT = ("-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, "
         "sans-serif")
_CELL = "padding: 10px 12px; border-bottom: 1px solid #eeeeee; vertical-align: top;"
_HEAD_CELL = ("padding: 8px 12px; text-align: left; font-size: 12px; color: #666666; "
              "text-transform: uppercase; letter-spacing: 0.04em; "
              "border-bottom: 2px solid #e0e0e0;")


def _stat_box(value: str, label: str) -> str:
    return (
        '<td width="33%" style="padding: 0 6px;">'
        '<div style="background: #f5f5f5; border-radius: 8px; padding: 14px; text-align: center;">'
        f'<div style="font-size: 22px; font-weight: bold; color: #333333;">{value}</div>'
        f'<div style="font-size: 13px; color: #666666;">{label}</div>'
        "</div></td>"
    )


def render_html(rows: list[tuple[dict, datetime | None]], unrecognised: list[str],
                now: datetime, scope_title: str, empty_text: str) -> str:
    """The HTML email: summary boxes, a table of archive copies and the next steps."""
    esc = html.escape
    count = len(rows)
    total_files = sum(a["files"] for a, _ in rows)
    total_size = format_size(sum(a["size"] for a, _ in rows))

    stats = (
        '<table role="presentation" width="100%" cellspacing="0" cellpadding="0" '
        'style="margin: 0 0 24px 0;"><tr>'
        + _stat_box(str(count), "to review")
        + _stat_box(str(total_files), "file" if total_files == 1 else "files")
        + _stat_box(esc(total_size), "in total")
        + "</tr></table>"
    )

    if rows:
        body_rows = []
        for i, (archive, archived_on) in enumerate(rows):
            stripe = "#fafafa" if i % 2 else "#ffffff"
            date = f"{archived_on.day} {archived_on:%b %Y}" if archived_on else "Unknown"
            age = f"{(now - archived_on).days} days" if archived_on else "?"
            files = f"{archive['files']} file{'' if archive['files'] == 1 else 's'}"
            body_rows.append(
                f'<tr style="background: {stripe};">'
                f'<td style="{_CELL}"><strong>{esc(archive["dataset_id"])}</strong><br>'
                f'<span style="font-size: 12px; color: #888888;">'
                f'{esc(archive["version_type"])} &middot; {files}</span></td>'
                f'<td style="{_CELL} white-space: nowrap;">{date}</td>'
                f'<td style="{_CELL} white-space: nowrap;">{age}</td>'
                f'<td style="{_CELL} white-space: nowrap; text-align: right;">'
                f'{esc(format_size(archive["size"]))}</td></tr>'
            )
        listing = (
            f'<h2 style="font-size: 16px; margin: 0 0 10px 0;">{esc(scope_title)}</h2>'
            '<table width="100%" cellspacing="0" cellpadding="0" '
            'style="border-collapse: collapse; font-size: 14px; margin: 0 0 24px 0;">'
            f'<tr><th style="{_HEAD_CELL}">Dataset</th><th style="{_HEAD_CELL}">Archived on</th>'
            f'<th style="{_HEAD_CELL}">Age</th>'
            f'<th style="{_HEAD_CELL} text-align: right;">Size</th></tr>'
            + "".join(body_rows) + "</table>"
        )
    else:
        # With unrecognised files there is still something to check, so don't say "nothing".
        note = ("<strong>No archive copies to review.</strong>" if unrecognised
                else f"<strong>Nothing to review this month.</strong> {esc(empty_text)}")
        listing = (
            '<div style="background: #f0fdf4; border: 1px solid #bbf7d0; color: #166534; '
            f'padding: 16px; border-radius: 8px; margin: 0 0 24px 0;">{note}</div>'
        )

    warning = ""
    if unrecognised:
        keys = "".join(f"<li><code>{esc(k)}</code></li>" for k in unrecognised)
        n = len(unrecognised)
        warning = (
            '<div style="background: #fffbeb; border: 1px solid #fde68a; color: #92400e; '
            'padding: 16px; border-radius: 8px; margin: 0 0 24px 0;">'
            f"<strong>{n} unrecognised file{'' if n == 1 else 's'}</strong> under "
            f"<code>archive/filestore/</code> {'doesn&#39;t' if n == 1 else 'don&#39;t'} follow the "
            "<code>&lt;version&gt;/&lt;dataset_id&gt;/&lt;stamp&gt;/&lt;file&gt;</code> layout. "
            "Check them by hand."
            f'<ul style="margin: 8px 0 0 0; padding-left: 20px; font-size: 13px;">{keys}</ul>'
            "</div>"
        )

    steps = ""
    folders = ""
    if rows:
        steps = (
            '<h2 style="font-size: 16px; margin: 0 0 8px 0;">What to do</h2>'
            '<ol style="margin: 0 0 24px 0; padding-left: 20px;">'
            "<li>Check that each copy is no longer needed.</li>"
            "<li>Get approval before deleting anything.</li>"
            "<li>Delete the approved copies by hand. This cannot be undone.</li>"
            "</ol>"
        )
        paths = "<br>".join(esc(a["prefix"]) + "/" for a, _ in rows)
        folders = (
            '<div style="background: #f5f5f5; border-radius: 8px; padding: 14px; '
            'margin: 0 0 24px 0;">'
            '<div style="font-size: 12px; color: #666666; margin-bottom: 6px;">'
            "Folders in the bucket</div>"
            f'<div style="font-family: Consolas, Menlo, monospace; font-size: 12px; '
            f'word-break: break-all;">{paths}</div></div>'
        )

    return (
        "<!DOCTYPE html><html><head><meta charset=\"utf-8\">"
        '<meta name="viewport" content="width=device-width, initial-scale=1.0"></head>'
        f'<body style="font-family: {_FONT}; line-height: 1.6; color: #333333; '
        'max-width: 600px; margin: 0 auto; padding: 20px;">'
        '<div style="background-color: #6b5fc7; '
        "background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); "
        'padding: 24px 30px; border-radius: 10px 10px 0 0;">'
        '<h1 style="color: #ffffff; margin: 0; font-size: 22px;">Monthly archive report</h1>'
        f'<div style="color: #e0e7ff; font-size: 14px;">DataIO &middot; '
        f"{now.day} {now:%B %Y}</div></div>"
        '<div style="background: #ffffff; padding: 30px; border: 1px solid #e0e0e0; '
        'border-top: none; border-radius: 0 0 10px 10px;">'
        + stats + listing + warning + steps + folders
        + '<p style="font-size: 12px; color: #888888; margin: 0;">'
        "Read-only report. Nothing was deleted, and nothing is deleted automatically.</p>"
        "</div></body></html>"
    )


def report_subject(count: int, unrecognised: int, now: datetime) -> str:
    copies = "archive copy" if count == 1 else "archive copies"
    subject = f"DataIO archive report {now:%Y-%m-%d}: {count} {copies} to review"
    if unrecognised:
        subject += f", {unrecognised} unrecognised file{'' if unrecognised == 1 else 's'}"
    return subject


def send_report(to_email: str, report: str, html_body: str, count: int, unrecognised: int,
                now: datetime, email_service: EmailService | None = None) -> int:
    """Email the report. Returns a non-zero exit code if it isn't sent, so cron logs it."""
    if email_service is None:
        # Imported here, not at the top: email_service reads its settings when it is
        # imported, and .env is only loaded by the filestore_service import above.
        from dataio.api.services.email_service import EmailService
        email_service = EmailService()

    subject = report_subject(count, unrecognised, now)
    text_body = (
        f"{report}\n\n"
        "Nothing is deleted automatically. Review the list and delete approved copies "
        "by hand.\n"
    )
    if not email_service.send_email(to_email, subject, html_body, text_body):
        print(f"\nFailed to email the report to {to_email}.", file=sys.stderr)
        return 1
    if email_service.debug_mode:
        # In debug mode send_email only prints the email and reports success.
        print(f"\nDEBUG_EMAIL is on: the email was printed, not sent to {to_email}.",
              file=sys.stderr)
        return 1
    print(f"\nReport emailed to {to_email}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
