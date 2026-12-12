from __future__ import annotations

from datetime import datetime, timezone

from dataio.api.archive_report import main


class _FakeFilestore:
    def __init__(self, archives, unrecognised=()):
        self.archives = archives
        self.unrecognised = list(unrecognised)

    def list_archives(self):
        return self.archives, self.unrecognised


def _archive(dataset_id: str, stamp: str, files: int = 1, size: int = 2048) -> dict:
    prefix = f"archive/filestore/STANDARDISED/{dataset_id}/{stamp}"
    return {"prefix": prefix, "version_type": "STANDARDISED", "dataset_id": dataset_id,
            "stamp": stamp, "files": files, "size": size}


NOW = datetime(2026, 11, 20, tzinfo=timezone.utc)
OLD = _archive("CS0007DS0999", "20261016T064317Z", files=4, size=3 * 1024 * 1024)
RECENT = _archive("CS0007DS0998", "20261110T000000Z")
BAD_STAMP = _archive("CS0007DS0997", "not-a-stamp")


def test_lists_only_archives_past_the_cutoff(capsys):
    assert main([], filestore=_FakeFilestore([OLD, RECENT]), now=NOW) == 0

    out = capsys.readouterr().out
    assert "(1 of 2)" in out
    assert "CS0007DS0999" in out and "2026-10-16" in out and "34 days" in out and "3.0 MB" in out
    assert "CS0007DS0998" not in out
    assert "Read-only: nothing was deleted." in out


def test_all_lists_every_archive(capsys):
    main(["--all"], filestore=_FakeFilestore([OLD, RECENT]), now=NOW)

    out = capsys.readouterr().out
    assert "(2 of 2)" in out and "CS0007DS0998" in out


def test_older_than_days_moves_the_cutoff(capsys):
    main(["--older-than-days", "5"], filestore=_FakeFilestore([OLD, RECENT]), now=NOW)

    assert "(2 of 2)" in capsys.readouterr().out


def test_an_unreadable_stamp_is_always_listed(capsys):
    main([], filestore=_FakeFilestore([BAD_STAMP]), now=NOW)

    out = capsys.readouterr().out
    assert "CS0007DS0997" in out and "unknown" in out


def test_keys_outside_the_layout_are_reported(capsys):
    main([], filestore=_FakeFilestore([], ["archive/filestore/STANDARDISED/stray.csv"]), now=NOW)

    out = capsys.readouterr().out
    assert "(0 of 0)" in out
    assert "archive/filestore/STANDARDISED/stray.csv" in out


def test_a_shortened_stamp_is_not_read_as_a_date(capsys):
    # strptime alone would read "2026111T..." as 1 November 2026 and hide it.
    main([], filestore=_FakeFilestore([_archive("CS0007DS0996", "2026111T000000Z")]), now=NOW)

    out = capsys.readouterr().out
    assert "CS0007DS0996" in out and "unknown" in out


class _FakeEmail:
    def __init__(self, ok=True, debug_mode=False):
        self.ok = ok
        self.debug_mode = debug_mode
        self.sent = []

    def send_email(self, to_email, subject, html_body, text_body=None):
        self.sent.append((to_email, subject, html_body, text_body))
        return self.ok


def test_email_sends_the_report(capsys):
    email = _FakeEmail()
    code = main(["--email", "team@example.org"], filestore=_FakeFilestore([OLD, RECENT]),
                now=NOW, email_service=email)

    assert code == 0
    [(to, subject, html_body, text_body)] = email.sent
    assert to == "team@example.org"
    assert subject == "DataIO archive report 2026-11-20: 1 archive copy to review"
    assert "CS0007DS0999" in text_body and "Nothing is deleted automatically" in text_body
    assert "Monthly archive report" in html_body and "20 November 2026" in html_body
    assert "<strong>CS0007DS0999</strong>" in html_body and "16 Oct 2026" in html_body
    assert "What to do" in html_body
    assert "archive/filestore/STANDARDISED/CS0007DS0999/20261016T064317Z/" in html_body
    assert "Nothing to review this month" not in html_body
    assert "Report emailed to team@example.org." in capsys.readouterr().out


def test_email_escapes_html(capsys):
    email = _FakeEmail()
    main(["--email", "a@b.org"], filestore=_FakeFilestore([], ["archive/filestore/<x>.csv"]),
         now=NOW, email_service=email)

    html_body = email.sent[0][2]
    assert "&lt;x&gt;.csv" in html_body and "<x>" not in html_body


def test_failed_email_returns_an_error(capsys):
    code = main(["--email", "a@b.org"], filestore=_FakeFilestore([OLD]),
                now=NOW, email_service=_FakeEmail(ok=False))

    assert code == 1
    assert "Failed to email the report" in capsys.readouterr().err


def test_no_email_without_the_flag(capsys):
    email = _FakeEmail()
    main([], filestore=_FakeFilestore([OLD]), now=NOW, email_service=email)

    assert email.sent == []


def test_email_is_sent_for_an_empty_month(capsys):
    email = _FakeEmail()
    code = main(["--email", "a@b.org"], filestore=_FakeFilestore([RECENT]),
                now=NOW, email_service=email)

    assert code == 0
    assert email.sent[0][1] == "DataIO archive report 2026-11-20: 0 archive copies to review"
    assert "(0 of 1)" in email.sent[0][3]
    html_body = email.sent[0][2]
    assert "Nothing to review this month" in html_body
    assert "What to do" not in html_body and "<th" not in html_body


def test_subject_mentions_unrecognised_files(capsys):
    email = _FakeEmail()
    main(["--email", "a@b.org"], filestore=_FakeFilestore([], ["archive/filestore/x.csv"]),
         now=NOW, email_service=email)

    assert email.sent[0][1].endswith("0 archive copies to review, 1 unrecognised file")


def test_debug_mode_is_not_reported_as_sent(capsys):
    email = _FakeEmail(debug_mode=True)
    code = main(["--email", "a@b.org"], filestore=_FakeFilestore([OLD]),
                now=NOW, email_service=email)

    captured = capsys.readouterr()
    assert code == 1
    assert "DEBUG_EMAIL is on" in captured.err
    assert "Report emailed" not in captured.out


def test_email_html_escapes_values_from_the_bucket(capsys):
    email = _FakeEmail()
    hostile = _archive("<script>x</script>", "20261016T064317Z")
    main(["--email", "a@b.org"], filestore=_FakeFilestore([hostile], ["archive/<script>y.csv"]),
         now=NOW, email_service=email)

    html_body = email.sent[0][2]
    assert "<script>" not in html_body
    assert "&lt;script&gt;x&lt;/script&gt;" in html_body
    assert "archive/&lt;script&gt;y.csv" in html_body


def test_email_html_for_an_unreadable_stamp(capsys):
    email = _FakeEmail()
    main(["--email", "a@b.org"], filestore=_FakeFilestore([BAD_STAMP]), now=NOW,
         email_service=email)

    html_body = email.sent[0][2]
    assert "CS0007DS0997" in html_body and "Unknown" in html_body and ">?<" in html_body


def test_email_html_titles_and_empty_notes(capsys):
    email = _FakeEmail()
    main(["--email", "a@b.org"], filestore=_FakeFilestore([OLD]), now=NOW, email_service=email)
    assert "Archive copies at least 30 days old" in email.sent[0][2]

    main(["--all", "--email", "a@b.org"], filestore=_FakeFilestore([]), now=NOW,
         email_service=email)
    assert "No archive copies found." in email.sent[1][2]
    assert "No all" not in email.sent[1][2]


def test_email_html_warns_about_unrecognised_files(capsys):
    email = _FakeEmail()
    main(["--email", "a@b.org"], filestore=_FakeFilestore([], ["archive/filestore/x.csv"]),
         now=NOW, email_service=email)

    html_body = email.sent[0][2]
    assert "1 unrecognised file" in html_body and "doesn&#39;t follow" in html_body
    assert "No archive copies to review." in html_body
    assert "Nothing to review this month" not in html_body


def test_email_html_dates_have_no_leading_zero(capsys):
    email = _FakeEmail()
    early = _archive("CS0007DS0995", "20261005T000000Z")
    main(["--email", "a@b.org"], filestore=_FakeFilestore([early]),
         now=datetime(2026, 11, 5, tzinfo=timezone.utc), email_service=email)

    html_body = email.sent[0][2]
    assert "5 Oct 2026" in html_body and "05 Oct" not in html_body
    assert "5 November 2026" in html_body and "05 November" not in html_body
    assert "1 file<" in html_body
