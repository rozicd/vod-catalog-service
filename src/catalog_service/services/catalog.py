import base64
import json
import logging

from botocore.exceptions import BotoCoreError, ClientError
from opentelemetry import metrics

from catalog_service.clients.aws import get_dynamodb_resource
from catalog_service.config import settings
from catalog_service.schemas import CatalogEntry, MediaAssetRef, RenditionRef

logger = logging.getLogger(__name__)

_meter = metrics.get_meter(__name__)
_catalog_ingested_total = _meter.create_counter(
    "catalog_entries_ingested_total",
    unit="1",
    description="Number of upload events ingested into the catalog, by outcome",
)
_transcoding_events_ingested_total = _meter.create_counter(
    "catalog_transcoding_events_ingested_total",
    unit="1",
    description="Number of transcoding.completed/.failed events ingested into the catalog, by outcome",
)


class CatalogStorageError(Exception):
    """Reading from/writing to DynamoDB failed."""


def ingest_upload_event(event: dict) -> None:
    """Create/overwrite this event's catalog entry from an upload-service
    `upload.created` message. Called by the SQS worker (worker.py), not from
    any API route. Idempotent by construction — re-processing the same
    upload_id (e.g. after an at-least-once redelivery) just overwrites the
    same item with the same data."""
    entry = _from_upload_event(event)
    table = get_dynamodb_resource().Table(settings.dynamodb_table_name)
    try:
        table.put_item(Item=_to_item(entry))
    except (BotoCoreError, ClientError) as exc:
        logger.exception("failed to ingest catalog entry %s", entry.upload_id)
        _catalog_ingested_total.add(1, {"status": "storage_error"})
        raise CatalogStorageError("failed to ingest catalog entry") from exc
    _catalog_ingested_total.add(1, {"status": "ingested"})


def ingest_transcoding_event(event: dict) -> None:
    """Update an existing catalog entry's availability/renditions from a
    transcoding-service `transcoding.completed`/`transcoding.failed` message.
    Called by the transcoding-events SQS worker (worker_transcoding.py), not
    from any API route.

    If the entry doesn't exist yet, raises CatalogStorageError so the caller
    leaves the message for redelivery, rather than dropping the update —
    upload.created and this event arrive via two independent SNS
    subscriptions with no cross-queue ordering guarantee, so a transcoding
    event can in principle be processed before this service's own
    upload.created consumer has created the entry (unlikely in practice,
    since transcoding takes far longer than a DynamoDB write, but possible).
    """
    upload_id = event["upload_id"]
    table = get_dynamodb_resource().Table(settings.dynamodb_table_name)

    try:
        item = table.get_item(Key={"upload_id": upload_id}).get("Item")
    except (BotoCoreError, ClientError) as exc:
        logger.exception("failed to read catalog entry %s for transcoding update", upload_id)
        _transcoding_events_ingested_total.add(1, {"status": "storage_error"})
        raise CatalogStorageError("failed to read catalog entry") from exc

    if item is None:
        logger.warning(
            "catalog entry %s not found yet for transcoding event; leaving for redelivery", upload_id
        )
        _transcoding_events_ingested_total.add(1, {"status": "entry_not_found"})
        raise CatalogStorageError(f"catalog entry {upload_id} not found yet")

    entry = _from_item(item).model_copy(
        update={
            "availability_status": "ready" if event["status"] == "completed" else "failed",
            "renditions": [
                RenditionRef(
                    resolution=r["resolution"],
                    s3_bucket=r["s3_bucket"],
                    s3_key=r["s3_key"],
                    content_type=r["content_type"],
                )
                for r in event.get("renditions", [])
            ],
        }
    )

    try:
        table.put_item(Item=_to_item(entry))
    except (BotoCoreError, ClientError) as exc:
        logger.exception("failed to update catalog entry %s from transcoding event", upload_id)
        _transcoding_events_ingested_total.add(1, {"status": "storage_error"})
        raise CatalogStorageError("failed to update catalog entry") from exc
    _transcoding_events_ingested_total.add(1, {"status": "ingested"})


def get_entry(upload_id: str) -> CatalogEntry | None:
    table = get_dynamodb_resource().Table(settings.dynamodb_table_name)
    try:
        item = table.get_item(Key={"upload_id": upload_id}).get("Item")
    except (BotoCoreError, ClientError) as exc:
        logger.exception("failed to read catalog entry %s", upload_id)
        raise CatalogStorageError("failed to read catalog entry") from exc
    return _from_item(item) if item is not None else None


def list_entries(
    *,
    tag: str | None = None,
    q: str | None = None,
    limit: int = 50,
    cursor: str | None = None,
) -> tuple[list[CatalogEntry], str | None]:
    # `scan` with a FilterExpression is O(table size), not a real search
    # index — acceptable at this project's local-dev data scale, but this is
    # the first place to revisit if/when the catalog needs to handle
    # meaningfully large data volumes.
    table = get_dynamodb_resource().Table(settings.dynamodb_table_name)
    scan_kwargs: dict = {"Limit": limit}

    filter_parts = []
    expression_values = {}
    if tag is not None:
        filter_parts.append("contains(tags, :tag)")
        expression_values[":tag"] = tag
    if q is not None:
        filter_parts.append("contains(title, :q)")
        expression_values[":q"] = q
    if filter_parts:
        scan_kwargs["FilterExpression"] = " and ".join(filter_parts)
        scan_kwargs["ExpressionAttributeValues"] = expression_values
    if cursor is not None:
        scan_kwargs["ExclusiveStartKey"] = _decode_cursor(cursor)

    try:
        response = table.scan(**scan_kwargs)
    except (BotoCoreError, ClientError) as exc:
        logger.exception("failed to list catalog entries")
        raise CatalogStorageError("failed to list catalog entries") from exc

    entries = [_from_item(item) for item in response.get("Items", [])]
    last_evaluated_key = response.get("LastEvaluatedKey")
    next_cursor = _encode_cursor(last_evaluated_key) if last_evaluated_key else None
    return entries, next_cursor


def _from_upload_event(event: dict) -> CatalogEntry:
    # Extract only the fields catalog-service actually owns, rather than
    # trusting the event's shape wholesale — upload-service's asset structs
    # carry extra fields (size_bytes, original_filename, is_default) that
    # aren't part of this service's MediaAssetRef.
    return CatalogEntry(
        upload_id=event["upload_id"],
        title=event["title"],
        description=event.get("description"),
        tags=list(event.get("tags") or []),
        content=MediaAssetRef(
            s3_bucket=event["content"]["s3_bucket"],
            s3_key=event["content"]["s3_key"],
            content_type=event["content"]["content_type"],
        ),
        thumbnail=MediaAssetRef(
            s3_bucket=event["thumbnail"]["s3_bucket"],
            s3_key=event["thumbnail"]["s3_key"],
            content_type=event["thumbnail"]["content_type"],
        ),
        availability_status="processing",
        created_at=event["created_at"],
    )


def _encode_cursor(key: dict) -> str:
    return base64.urlsafe_b64encode(json.dumps(key).encode()).decode()


def _decode_cursor(cursor: str) -> dict:
    return json.loads(base64.urlsafe_b64decode(cursor.encode()).decode())


def _to_item(entry: CatalogEntry) -> dict:
    return {
        "upload_id": entry.upload_id,
        "title": entry.title,
        "description": entry.description,
        "tags": entry.tags,
        "content_s3_bucket": entry.content.s3_bucket,
        "content_s3_key": entry.content.s3_key,
        "content_content_type": entry.content.content_type,
        "thumbnail_s3_bucket": entry.thumbnail.s3_bucket,
        "thumbnail_s3_key": entry.thumbnail.s3_key,
        "thumbnail_content_type": entry.thumbnail.content_type,
        "availability_status": entry.availability_status,
        "renditions": [r.model_dump() for r in entry.renditions],
        "created_at": entry.created_at.isoformat(),
    }


def _from_item(item: dict) -> CatalogEntry:
    return CatalogEntry(
        upload_id=item["upload_id"],
        title=item["title"],
        description=item.get("description"),
        tags=list(item.get("tags", [])),
        content=MediaAssetRef(
            s3_bucket=item["content_s3_bucket"],
            s3_key=item["content_s3_key"],
            content_type=item["content_content_type"],
        ),
        thumbnail=MediaAssetRef(
            s3_bucket=item["thumbnail_s3_bucket"],
            s3_key=item["thumbnail_s3_key"],
            content_type=item["thumbnail_content_type"],
        ),
        availability_status=item["availability_status"],
        renditions=[RenditionRef(**r) for r in item.get("renditions", [])],
        created_at=item["created_at"],
    )
