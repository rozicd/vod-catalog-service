from datetime import datetime, timezone

from fastapi.testclient import TestClient

from catalog_service.config import settings
from catalog_service.main import app
from catalog_service.schemas import CatalogEntry, MediaAssetRef
from catalog_service.services import catalog as catalog_service

client = TestClient(app)


def _put_entry(table, upload_id: str, *, title: str = "Movie") -> None:
    entry = CatalogEntry(
        upload_id=upload_id,
        title=title,
        description="a movie",
        tags=["action"],
        content=MediaAssetRef(s3_bucket="b", s3_key=f"{upload_id}/content", content_type="video/mp4"),
        thumbnail=MediaAssetRef(s3_bucket="b", s3_key=f"{upload_id}/thumb", content_type="image/jpeg"),
        availability_status="processing",
        created_at=datetime.now(timezone.utc),
    )
    table.put_item(Item=catalog_service._to_item(entry))


def test_get_entry_returns_200(dynamodb_table):
    _put_entry(dynamodb_table, "u1")

    response = client.get("/catalog/u1")

    assert response.status_code == 200
    assert response.json()["upload_id"] == "u1"


def test_get_entry_returns_404(dynamodb_table):
    response = client.get("/catalog/does-not-exist")

    assert response.status_code == 404


def test_get_entry_returns_502_on_storage_error(dynamodb_table, monkeypatch):
    monkeypatch.setattr(settings, "dynamodb_table_name", "no-such-table")

    response = client.get("/catalog/u1")

    assert response.status_code == 502


def test_list_entries_returns_200(dynamodb_table):
    _put_entry(dynamodb_table, "u1")
    _put_entry(dynamodb_table, "u2")

    response = client.get("/catalog")

    assert response.status_code == 200
    body = response.json()
    assert {item["upload_id"] for item in body["items"]} == {"u1", "u2"}
    assert body["next_cursor"] is None


def test_list_entries_respects_limit(dynamodb_table):
    for i in range(3):
        _put_entry(dynamodb_table, f"u{i}")

    response = client.get("/catalog", params={"limit": 2})

    assert response.status_code == 200
    body = response.json()
    assert len(body["items"]) == 2
    assert body["next_cursor"] is not None
