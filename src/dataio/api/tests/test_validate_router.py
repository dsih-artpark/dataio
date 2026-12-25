from __future__ import annotations

import io
import json
import os
import tempfile
import time
from types import SimpleNamespace

import pytest
import yaml
from fastapi.testclient import TestClient

os.environ.setdefault("DB_HOST", "localhost")
os.environ.setdefault("DB_PORT", "5432")
os.environ.setdefault("DB_USER", "postgres")
os.environ.setdefault("DB_PASSWORD", "password")
os.environ.setdefault("DB_NAME", "catalogue")
os.environ.setdefault("JWT_SECRET_KEY", "test-secret")

from dataio.api import app
from dataio.api.auth import get_user, providers
from dataio.api.models import User
from dataio.api.routers import validate as validate_router_module
from dataio.api.services import admin_dataset_service as admin_dataset_module
from dataio.api.services import web_admin_service as web_admin_module
from dataio.api.services.admin_dataset_service import AdminDatasetService
from dataio.api.services.web_admin_service import WebAdminService
from dataio.validate import DataIOValidationService, DataIOValidator, DatasetKind

client = TestClient(app)


@pytest.fixture(autouse=True)
def signed_in(monkeypatch):
    """Every request has a valid API key, unless a test removes this."""
    user = User(email="user@example.com", is_group=False, is_admin=False)
    monkeypatch.setitem(app.dependency_overrides, get_user, lambda: user)


VALIDATE_ROUTES = [route for route in app.routes if route.path.startswith("/api/v1/validate")]


@pytest.mark.parametrize("headers", [{}, {"X-API-Key": "dio_wrong"}], ids=["no key", "wrong key"])
@pytest.mark.parametrize("path", sorted(route.path for route in VALIDATE_ROUTES))
def test_validation_needs_an_api_key(monkeypatch, path, headers):
    monkeypatch.delitem(app.dependency_overrides, get_user)
    monkeypatch.setattr(providers, "check_api_key", lambda key: None)
    monkeypatch.setattr(
        validate_router_module.validation_service, "validate", lambda request: pytest.fail("validated")
    )
    upload_file = ("file", b"{}", "application/octet-stream")
    response = client.post(
        path,
        headers=headers,
        files={"manifest_file": upload_file, "table_file": upload_file, "geojson": upload_file},
        data={"dataset_kind": "tabular", "table_name": "sample"},
    )
    assert response.status_code == 401


def test_validation_accepts_a_valid_api_key(monkeypatch):
    monkeypatch.delitem(app.dependency_overrides, get_user)
    user = User(email="user@example.com", is_group=False, is_admin=False)
    monkeypatch.setattr(providers, "check_api_key", lambda key: user if key == "dio_right" else None)
    response = client.post(
        "/api/v1/validate",
        headers={"X-API-Key": "dio_right"},
        files={"manifest_file": ("manifest.yaml", manifest_with_path("sample.csv").encode())},
        data={"dataset_kind": "tabular", "data_files": json.dumps({"sample": "year\n2024\n"})},
    )
    assert response.status_code == 200
    assert response.json()["status"] == "pass"


def test_validate_tabular_endpoint(tmp_path):
    manifest_path = tmp_path / "manifest.yaml"
    data_path = tmp_path / "sample.csv"
    data_path.write_text("year,value\n2024,1\n", encoding="utf-8")
    manifest_path.write_text(
        f"""
metadataSpecVersion: v2
datasetTitle: Sample
datasetSlug: ts0001ds0001-sample-dataset
datasetDescription: Example
source: Test
category: {{ID: TS, name: Test}}
collection: {{ID: TS0001, name: Tests}}
datasetID: TS0001DS0001
datasetKind: tabular
datasetTables:
  sample:
    path: {data_path}
    dataDictionary:
      year:
        type: date
        format: "%Y"
        description: Year
        nullable: false
      value:
        type: int
        description: Value
        nullable: false
""",
        encoding="utf-8",
    )

    with manifest_path.open("rb") as manifest_file, data_path.open("rb") as data_file:
        response = client.post(
            "/api/v1/validate/tabular",
            files={
                "manifest_file": ("manifest.yaml", manifest_file, "application/x-yaml"),
                "table_file": ("sample.csv", data_file, "text/csv"),
            },
            data={"table_name": "sample"},
        )

    assert response.status_code == 200
    payload = response.json()
    assert payload["dataset_kind"] == "tabular"
    assert payload["status"] == "pass"


# --- The API checks only the content it is sent ---------------------------------------

MANIFEST = """
metadataSpecVersion: v2
datasetTitle: Sample
datasetSlug: ts0001ds0001-sample-dataset
datasetDescription: Example
source: Test
category: {ID: TS, name: Test}
collection: {ID: TS0001, name: Tests}
datasetID: TS0001DS0001
datasetKind: tabular
datasetTables:
  sample:
    path: PATH
    dataDictionary:
      year:
        type: int
        description: Year
        nullable: false
"""


def manifest_with_path(path) -> str:
    return MANIFEST.replace("PATH", json.dumps(str(path)))


@pytest.fixture
def local_file(tmp_path):
    """A local file that is not part of the request."""
    path = tmp_path / "local.txt"
    path.write_text("marker_column,year\nmarker_value,marker_year\n", encoding="utf-8")
    return path


def post_validate(manifest: str, **form):
    return client.post(
        "/api/v1/validate",
        files={"manifest_file": ("manifest.yaml", manifest.encode(), "application/x-yaml")},
        data={"dataset_kind": "tabular", **form},
    )


def test_data_files_value_is_read_as_content(local_file):
    response = post_validate(
        manifest_with_path("sample.csv"), data_files=json.dumps({"sample": str(local_file)})
    )
    assert response.status_code == 200
    assert "marker" not in response.text


def test_manifest_path_is_not_opened(local_file):
    response = post_validate(manifest_with_path(local_file))
    assert response.status_code == 200
    assert "marker" not in response.text
    assert response.json()["status"] == "fail"


def test_manifest_path_gives_the_same_answer_whether_or_not_it_exists(local_file):
    def codes(path):
        body = post_validate(manifest_with_path(path)).json()
        return body["status"], body["summary"], [
            (f["code"], f["message"].replace(str(path), "PATH")) for f in body["findings"]
        ]

    assert codes(local_file) == codes(local_file.with_name("absent.txt"))


def test_tabular_upload_for_another_table_does_not_open_the_manifest_path(local_file):
    response = client.post(
        "/api/v1/validate/tabular",
        files={
            "manifest_file": ("manifest.yaml", manifest_with_path(local_file).encode(), "application/x-yaml"),
            "table_file": ("other.csv", b"year\n2024\n", "text/csv"),
        },
        data={"table_name": "other"},
    )
    assert response.status_code == 200
    assert "marker" not in response.text


def test_inline_csv_in_data_files_is_still_checked():
    # DataIOValidator(deep_check=True) sends CSV text this way.
    good = post_validate(manifest_with_path("sample.csv"), data_files=json.dumps({"sample": "year\n2024\n"}))
    assert good.json()["status"] == "pass"
    assert good.json()["summary"]["rows_checked"] == 1

    bad = post_validate(manifest_with_path("sample.csv"), data_files=json.dumps({"sample": "year\nsoon\n"}))
    assert bad.json()["status"] == "fail"


@pytest.mark.parametrize("line_end", ["\n", "\r\n", "\r"], ids=["unix", "windows", "old-mac"])
def test_tabular_upload_leaves_no_file_behind(tmp_path, monkeypatch, line_end):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    response = client.post(
        "/api/v1/validate/tabular",
        files={
            "manifest_file": ("manifest.yaml", manifest_with_path("sample.csv").encode(), "application/x-yaml"),
            "table_file": ("sample.csv", f"\ufeffyear{line_end}2024{line_end}".encode(), "text/csv"),
        },
        data={"table_name": "sample"},
    )
    assert response.json()["status"] == "pass"
    assert response.json()["summary"]["rows_checked"] == 1
    assert list(tmp_path.iterdir()) == []


@pytest.fixture
def admin_service(monkeypatch):
    monkeypatch.setenv("AWS_BUCKET_NAME", os.getenv("AWS_BUCKET_NAME") or "test-bucket")
    service = WebAdminService()
    service._require_admin = lambda user: None
    return service


def upload(text: str, filename: str):
    return SimpleNamespace(file=io.BytesIO(text.encode()), filename=filename)


def test_admin_manifest_text_is_not_opened_as_a_path(admin_service, tmp_path):
    # A manifest upload whose whole text is the location of a real manifest.
    stored = tmp_path / "manifest.yaml"
    stored.write_text(manifest_with_path("sample.csv"), encoding="utf-8")
    result = admin_service.validate_dataset(
        None, DatasetKind.TABULAR, manifest_file=upload(str(stored), "manifest.yaml")
    )
    assert "dataset_title" not in result["inferred"]
    assert result["status"] == "fail"
    assert [f["code"] for f in result["findings"]] == ["invalid_manifest"]


def test_admin_table_upload_is_read_as_content(admin_service, local_file):
    result = admin_service.validate_dataset(
        None,
        DatasetKind.TABULAR,
        manifest_file=upload(manifest_with_path("sample.csv"), "manifest.yaml"),
        data_file=upload(str(local_file), "sample.csv"),
    )
    assert "marker" not in json.dumps(result)


def test_admin_geojson_upload_is_read_as_content(admin_service, tmp_path):
    stored = tmp_path / "stored.geojson"
    stored.write_text('{"type": "FeatureCollection", "features": [{}, {}]}', encoding="utf-8")
    result = admin_service.validate_dataset(
        None,
        DatasetKind.GEOJSON,
        manifest_file=upload(manifest_with_path("sample.csv").replace("tabular", "geojson"), "manifest.yaml"),
        data_file=upload(str(stored), "data.geojson"),
    )
    assert "feature_count" not in result["inferred"]
    assert [f["code"] for f in result["findings"] if f["severity"] == "error"] == ["invalid_data"]


def optional(manifest: str) -> str:
    return manifest.replace("    path:", "    required: false\n    path:")


def error_codes(response) -> list[str]:
    return [f["code"] for f in response.json()["findings"] if f["severity"] == "error"]


def test_an_empty_optional_table_was_still_uploaded():
    manifest = optional(manifest_with_path("sample.csv"))
    as_text = post_validate(manifest, data_files=json.dumps({"sample": ""}))
    as_file = client.post(
        "/api/v1/validate/tabular",
        files={
            "manifest_file": ("manifest.yaml", manifest.encode(), "application/x-yaml"),
            "table_file": ("sample.csv", b"", "text/csv"),
        },
        data={"table_name": "sample"},
    )
    assert error_codes(as_text) == error_codes(as_file) == []


def test_an_optional_table_named_in_the_manifest_must_be_uploaded():
    assert error_codes(post_validate(optional(manifest_with_path("sample.csv")))) == ["missing_table_file"]


def test_an_optional_table_without_a_path_may_be_left_out():
    manifest = optional(manifest_with_path("x")).replace('    path: "x"\n', "")
    assert "path:" not in manifest
    assert error_codes(post_validate(manifest)) == []


@pytest.mark.parametrize("module", [validate_router_module, admin_dataset_module, web_admin_module])
def test_every_api_service_checks_uploaded_content_only(module, monkeypatch):
    monkeypatch.setenv("AWS_BUCKET_NAME", os.getenv("AWS_BUCKET_NAME") or "test-bucket")
    seen = []

    class Recorder(DataIOValidationService):
        def __init__(self, **kwargs):
            seen.append(kwargs.get("allow_local_files", True))
            super().__init__(**kwargs)

    if module is validate_router_module:
        assert module.validation_service.allow_local_files is False
        return
    monkeypatch.setattr(module, "DataIOValidationService", Recorder)
    (AdminDatasetService if module is admin_dataset_module else WebAdminService)()
    assert seen and not any(seen)


def test_local_paths_still_work_outside_the_api(tmp_path):
    table = tmp_path / "sample.csv"
    table.write_text("year\n2024\n", encoding="utf-8")
    manifest = tmp_path / "manifest.yaml"
    manifest.write_text(manifest_with_path(table), encoding="utf-8")
    for data_files in ({"sample": str(table)}, {}):
        result = DataIOValidator().validate_tabular(manifest=str(manifest), data_files=data_files)
        assert result.status == "pass"
        assert result.summary.rows_checked == 1


# --- A manifest may not grow far beyond its own size -----------------------------------


def nested(first: str, wrap: str, levels: int = 5) -> str:
    """Extra manifest keys where every level repeats the one before it ten times."""
    lines = [f"a0: &a0 {first}"]
    for level in range(1, levels):
        repeated = ",".join([f"*a{level - 1}"] * 10)
        lines.append(f"a{level}: &a{level} {wrap.replace('REPEATED', repeated)}")
    return "\n".join(lines) + "\n"


OVERSIZED = {
    "nested lists": nested("[x,x,x,x,x,x,x,x,x,x]", "[REPEATED]"),
    "nested merges": nested("{w: 0, x: 1, y: 2, z: 3}", "{<<: [REPEATED]}"),
    "refers to itself": "extra: &extra [*extra]\n",
    "long key": '? "' + "k" * 20_000 + '"\n: [' + ",".join(["0"] * 1_000) + "]\n",
    "long value repeated": "text: &text " + "v" * 20_000 + "\ncopies: [" + ",".join(["*text"] * 1_000) + "]\n",
    "very deep": "extra: " + "[" * 150 + "]" * 150 + "\n",
    "extremely deep": "extra: " + "[" * 5_000 + "]" * 5_000 + "\n",
}


@pytest.mark.parametrize("extra", OVERSIZED.values(), ids=OVERSIZED.keys())
def test_a_manifest_that_expands_too_much_is_refused(extra):
    response = post_validate(
        manifest_with_path("sample.csv") + extra, data_files=json.dumps({"sample": "year\n2024\n"})
    )
    assert response.status_code == 200
    assert [f["code"] for f in response.json()["findings"]] == ["invalid_manifest"]
    assert "too large" in response.json()["findings"][0]["message"]


def json_manifest(table_name: str, columns: int) -> str:
    manifest = yaml.safe_load(manifest_with_path("sample.csv"))
    field = {"type": "int", "description": "Column", "nullable": False}
    manifest["datasetTables"] = {
        table_name: {"path": "x.csv", "dataDictionary": {f"c{i}": field for i in range(columns)}}
    }
    return json.dumps(manifest, indent="\t")


def test_the_limits_also_apply_to_json_the_yaml_reader_refuses():
    refused = post_validate(json_manifest("t" * 20_000, columns=300)).json()
    assert [f["code"] for f in refused["findings"]] == ["invalid_manifest"]
    assert "too large" in refused["findings"][0]["message"]

    # Indented with tabs, which only the JSON reader accepts.
    data_files = json.dumps({"sample": "c0,c1\n1,2\n"})
    assert post_validate(json_manifest("sample", columns=2), data_files=data_files).json()["status"] == "pass"


def test_a_list_used_as_a_key_is_refused():
    response = post_validate(manifest_with_path("sample.csv") + "? [a, b]\n: c\n")
    assert response.status_code == 200
    assert [f["code"] for f in response.json()["findings"]] == ["invalid_manifest"]
    assert "plain text" in response.json()["findings"][0]["message"]


def test_ordinary_aliases_and_merges_still_work():
    manifest = manifest_with_path("sample.csv").replace(
        "  sample:\n", "  sample: &sample\n"
    ) + "  copy:\n    <<: *sample\n  again: *sample\n"
    response = post_validate(
        manifest,
        data_files=json.dumps({name: "year\n2024\n" for name in ("sample", "copy", "again")}),
    )
    assert response.json()["status"] == "pass"
    assert response.json()["summary"]["tables_checked"] == 3


def test_a_large_ordinary_manifest_still_works():
    columns = [f"column_{i}" for i in range(2_000)]
    fields = "".join(
        f"      {name}:\n        type: int\n        description: Column {name}\n        nullable: false\n"
        for name in columns
    )
    head = manifest_with_path("sample.csv").split("      year:")[0]
    csv_text = ",".join(columns) + "\n" + ",".join(["1"] * len(columns)) + "\n"
    response = post_validate(head + fields, data_files=json.dumps({"sample": csv_text}))
    assert response.json()["status"] == "pass"


def test_a_manifest_with_many_errors_is_answered_quickly():
    head = manifest_with_path("sample.csv").split("      year:")[0]
    fields = "".join(f"      column_{i}: 1\n" for i in range(4_000))
    started = time.monotonic()
    response = post_validate(head + fields)
    assert time.monotonic() - started < 8
    assert len(response.json()["findings"]) == 4_000


def test_extremely_deep_json_is_refused():
    response = post_validate("{\n\t\"extra\": " + "[" * 100_000 + "]" * 100_000 + "}")
    assert response.status_code == 200
    assert "too deeply nested" in response.json()["findings"][0]["message"]


def test_a_very_long_manifest_is_refused_before_it_is_read(monkeypatch):
    monkeypatch.setattr(yaml, "compose", lambda *_args: pytest.fail("read"))
    response = post_validate(manifest_with_path("sample.csv") + "# " + "x" * 1_000_000 + "\n")
    assert [f["code"] for f in response.json()["findings"]] == ["invalid_manifest"]
    assert "too large" in response.json()["findings"][0]["message"]


def test_the_size_limits_do_not_apply_outside_the_api():
    codes = [f"code_{i}" for i in range(100_000)]
    manifest = manifest_with_path("sample.csv").replace("type: int", f"type: string\n        allowedValues: {json.dumps(codes)}")
    data_files = {"sample": "year\ncode_1\n"}
    assert DataIOValidator().validate_tabular(manifest=manifest, data_files=data_files).status == "pass"
    assert error_codes(post_validate(manifest, data_files=json.dumps(data_files))) == ["invalid_manifest"]


def test_an_empty_file_for_a_required_table_is_reported_as_empty():
    findings = post_validate(manifest_with_path("sample.csv"), data_files=json.dumps({"sample": ""})).json()["findings"]
    assert [f["message"] for f in findings] == ["The file for required table 'sample' is empty."]


def test_text_that_is_not_valid_unicode_is_still_checked():
    manifest = manifest_with_path("sample.csv").replace("type: int", "type: string")
    response = post_validate(manifest, data_files='{"sample": "year\\n\\ud800\\n"}')
    assert response.status_code == 200
    assert response.json()["summary"]["rows_checked"] == 1
