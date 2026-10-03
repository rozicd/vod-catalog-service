import json
from datetime import datetime, timezone

from catalog_service.clients.aws import get_sqs_client
from catalog_service.schemas import CatalogEntry, MediaAssetRef
from catalog_service.services import catalog as catalog_service
from catalog_service.worker_transcoding import poll_once


def _seed_entry(dynamodb_table, upload_id: str) -> None:
    entry = CatalogEntry(
        upload_id=upload_id,
        title="Movie",
        description=None,
        tags=[],
        content=MediaAssetRef(s3_bucket="b", s3_key=f"{upload_id}/content", content_type="video/mp4"),
        thumbnail=MediaAssetRef(s3_bucket="b", s3_key=f"{upload_id}/thumb", content_type="image/jpeg"),
        availability_status="processing",
        created_at=datetime.now(timezone.utc),
    )
    dynamodb_table.put_item(Item=catalog_service._to_item(entry))


def test_poll_once_ingests_and_deletes_message(dynamodb_table, transcoding_events_sqs_queue, make_transcoding_event):
    _seed_entry(dynamodb_table, "u1")
    client = get_sqs_client()
    client.send_message(
        QueueUrl=transcoding_events_sqs_queue, MessageBody=json.dumps(make_transcoding_event("u1"))
    )

    processed = poll_once(client)

    assert processed == 1
    assert catalog_service.get_entry("u1").availability_status == "ready"
    remaining = client.receive_message(QueueUrl=transcoding_events_sqs_queue, WaitTimeSeconds=0)
    assert "Messages" not in remaining


def test_poll_once_leaves_malformed_message_for_redelivery(dynamodb_table, transcoding_events_sqs_queue):
    client = get_sqs_client()
    client.send_message(QueueUrl=transcoding_events_sqs_queue, MessageBody="not valid json")

    processed = poll_once(client)

    assert processed == 1
    attrs_not_visible = client.get_queue_attributes(
        QueueUrl=transcoding_events_sqs_queue, AttributeNames=["ApproximateNumberOfMessagesNotVisible"]
    )
    assert int(attrs_not_visible["Attributes"]["ApproximateNumberOfMessagesNotVisible"]) == 1


def test_poll_once_leaves_message_for_redelivery_when_entry_not_found(
    dynamodb_table, transcoding_events_sqs_queue, make_transcoding_event
):
    # No corresponding upload.created ingested yet for this upload_id.
    client = get_sqs_client()
    client.send_message(
        QueueUrl=transcoding_events_sqs_queue,
        MessageBody=json.dumps(make_transcoding_event("does-not-exist")),
    )

    processed = poll_once(client)

    assert processed == 1
    attrs_not_visible = client.get_queue_attributes(
        QueueUrl=transcoding_events_sqs_queue, AttributeNames=["ApproximateNumberOfMessagesNotVisible"]
    )
    assert int(attrs_not_visible["Attributes"]["ApproximateNumberOfMessagesNotVisible"]) == 1


def test_poll_once_no_messages_returns_zero(transcoding_events_sqs_queue):
    client = get_sqs_client()

    processed = poll_once(client)

    assert processed == 0
