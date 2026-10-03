from datetime import datetime, timezone

import pytest

from catalog_service.config import settings
from catalog_service.schemas import CatalogEntry, MediaAssetRef
from catalog_service.services import catalog as catalog_service


def _make_entry(upload_id: str, *, title: str = "Movie", tags: list[str] | None = None) -> CatalogEntry:
    return CatalogEntry(
        upload_id=upload_id,
        title=title,
        description="a movie",
        tags=tags if tags is not None else ["action"],
        content=MediaAssetRef(s3_bucket="b", s3_key=f"{upload_id}/content", content_type="video/mp4"),
        thumbnail=MediaAssetRef(s3_bucket="b", s3_key=f"{upload_id}/thumb", content_type="image/jpeg"),
        availability_status="processing",
        created_at=datetime.now(timezone.utc),
    )


def _put(table, entry: CatalogEntry) -> None:
    table.put_item(Item=catalog_service._to_item(entry))


def test_get_entry_hit(dynamodb_table):
    entry = _make_entry("u1")
    _put(dynamodb_table, entry)

    result = catalog_service.get_entry("u1")

    assert result is not None
    assert result.upload_id == "u1"
    assert result.title == "Movie"


def test_get_entry_miss(dynamodb_table):
    assert catalog_service.get_entry("does-not-exist") is None


def test_get_entry_storage_error(dynamodb_table, monkeypatch):
    monkeypatch.setattr(settings, "dynamodb_table_name", "no-such-table")

    with pytest.raises(catalog_service.CatalogStorageError):
        catalog_service.get_entry("u1")


def test_list_entries_no_filter(dynamodb_table):
    _put(dynamodb_table, _make_entry("u1"))
    _put(dynamodb_table, _make_entry("u2"))

    entries, next_cursor = catalog_service.list_entries()

    assert {e.upload_id for e in entries} == {"u1", "u2"}
    assert next_cursor is None


def test_list_entries_filter_by_tag(dynamodb_table):
    _put(dynamodb_table, _make_entry("u1", tags=["comedy"]))
    _put(dynamodb_table, _make_entry("u2", tags=["action"]))

    entries, _ = catalog_service.list_entries(tag="action")

    assert [e.upload_id for e in entries] == ["u2"]


def test_list_entries_filter_by_title(dynamodb_table):
    _put(dynamodb_table, _make_entry("u1", title="Space Odyssey"))
    _put(dynamodb_table, _make_entry("u2", title="Comedy Hour"))

    entries, _ = catalog_service.list_entries(q="Odyssey")

    assert [e.upload_id for e in entries] == ["u1"]


def test_list_entries_pagination_cursor_round_trip(dynamodb_table):
    for i in range(3):
        _put(dynamodb_table, _make_entry(f"u{i}"))

    first_page, cursor = catalog_service.list_entries(limit=2)
    assert len(first_page) == 2
    assert cursor is not None

    second_page, next_cursor = catalog_service.list_entries(limit=2, cursor=cursor)
    assert len(second_page) == 1
    assert next_cursor is None

    seen_ids = {e.upload_id for e in first_page} | {e.upload_id for e in second_page}
    assert seen_ids == {"u0", "u1", "u2"}


def test_list_entries_storage_error(dynamodb_table, monkeypatch):
    monkeypatch.setattr(settings, "dynamodb_table_name", "no-such-table")

    with pytest.raises(catalog_service.CatalogStorageError):
        catalog_service.list_entries()


def test_ingest_upload_event_creates_entry(dynamodb_table, make_upload_event):
    catalog_service.ingest_upload_event(make_upload_event("u1"))

    entry = catalog_service.get_entry("u1")

    assert entry is not None
    assert entry.title == "Space Odyssey"
    assert entry.tags == ["scifi", "classic"]
    assert entry.content.s3_key == "u1/content/movie.mp4"
    assert entry.thumbnail.s3_key == "u1/thumbnail/thumb.jpg"
    # extra upload-service-only fields (size_bytes, original_filename, is_default)
    # must not leak into the catalog's own asset representation
    assert not hasattr(entry.content, "size_bytes")
    assert entry.availability_status == "processing"


def test_ingest_upload_event_overwrites_on_redelivery(dynamodb_table, make_upload_event):
    catalog_service.ingest_upload_event(make_upload_event("u1"))
    catalog_service.ingest_upload_event(make_upload_event("u1"))

    entries, _ = catalog_service.list_entries()

    assert len(entries) == 1


def test_ingest_upload_event_storage_error(dynamodb_table, monkeypatch, make_upload_event):
    monkeypatch.setattr(settings, "dynamodb_table_name", "no-such-table")

    with pytest.raises(catalog_service.CatalogStorageError):
        catalog_service.ingest_upload_event(make_upload_event("u1"))


def test_ingest_transcoding_event_marks_ready_with_renditions(dynamodb_table, make_transcoding_event):
    _put(dynamodb_table, _make_entry("u1"))

    catalog_service.ingest_transcoding_event(make_transcoding_event("u1", status="completed"))

    entry = catalog_service.get_entry("u1")
    assert entry.availability_status == "ready"
    assert [r.resolution for r in entry.renditions] == ["1080p", "720p"]


def test_ingest_transcoding_event_marks_failed_with_no_renditions(dynamodb_table, make_transcoding_event):
    _put(dynamodb_table, _make_entry("u1"))

    catalog_service.ingest_transcoding_event(
        make_transcoding_event("u1", status="failed", failure_reason="ffmpeg exited 1")
    )

    entry = catalog_service.get_entry("u1")
    assert entry.availability_status == "failed"
    assert entry.renditions == []


def test_ingest_transcoding_event_entry_not_found_raises_for_redelivery(dynamodb_table, make_transcoding_event):
    # No upload.created ingested yet for this upload_id — the two events
    # arrive via independent SNS subscriptions with no ordering guarantee.
    with pytest.raises(catalog_service.CatalogStorageError):
        catalog_service.ingest_transcoding_event(make_transcoding_event("does-not-exist"))


def test_ingest_transcoding_event_preserves_title_and_tags(dynamodb_table, make_transcoding_event):
    _put(dynamodb_table, _make_entry("u1", title="Space Odyssey", tags=["scifi"]))

    catalog_service.ingest_transcoding_event(make_transcoding_event("u1"))

    entry = catalog_service.get_entry("u1")
    assert entry.title == "Space Odyssey"
    assert entry.tags == ["scifi"]


def test_ingest_transcoding_event_storage_error(dynamodb_table, monkeypatch, make_transcoding_event):
    _put(dynamodb_table, _make_entry("u1"))
    monkeypatch.setattr(settings, "dynamodb_table_name", "no-such-table")

    with pytest.raises(catalog_service.CatalogStorageError):
        catalog_service.ingest_transcoding_event(make_transcoding_event("u1"))
