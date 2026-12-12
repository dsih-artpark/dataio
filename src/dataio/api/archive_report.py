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
        return send_report(args.email, report, len(rows), len(unrecognised), now, email_service)
    return 0


def report_subject(count: int, unrecognised: int, now: datetime) -> str:
    copies = "archive copy" if count == 1 else "archive copies"
    subject = f"DataIO archive report {now:%Y-%m-%d}: {count} {copies} to review"
    if unrecognised:
        subject += f", {unrecognised} unrecognised file{'' if unrecognised == 1 else 's'}"
    return subject


def send_report(to_email: str, report: str, count: int, unrecognised: int, now: datetime,
                email_service: EmailService | None = None) -> int:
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
    html_body = f"<pre style=\"font-family: monospace\">{html.escape(text_body)}</pre>"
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
