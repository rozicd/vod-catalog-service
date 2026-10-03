import json

from catalog_service.clients.aws import get_sqs_client
from catalog_service.services import catalog as catalog_service
from catalog_service.worker import poll_once


def test_poll_once_ingests_and_deletes_message(sqs_queue, dynamodb_table, make_upload_event):
    client = get_sqs_client()
    client.send_message(QueueUrl=sqs_queue, MessageBody=json.dumps(make_upload_event("u1")))

    processed = poll_once(client)

    assert processed == 1
    assert catalog_service.get_entry("u1") is not None
    # message must be gone from the queue after successful processing
    remaining = client.receive_message(QueueUrl=sqs_queue, WaitTimeSeconds=0)
    assert "Messages" not in remaining


def test_poll_once_leaves_malformed_message_for_redelivery(sqs_queue, dynamodb_table):
    client = get_sqs_client()
    client.send_message(QueueUrl=sqs_queue, MessageBody="not valid json")

    processed = poll_once(client)

    assert processed == 1
    # not deleted — still owned by this receive's visibility timeout.
    # ApproximateNumberOfMessagesNotVisible reflects messages held by an
    # unacked receive, which is what proves it wasn't removed from the queue.
    attrs_not_visible = client.get_queue_attributes(
        QueueUrl=sqs_queue, AttributeNames=["ApproximateNumberOfMessagesNotVisible"]
    )
    assert int(attrs_not_visible["Attributes"]["ApproximateNumberOfMessagesNotVisible"]) == 1


def test_poll_once_no_messages_returns_zero(sqs_queue):
    client = get_sqs_client()

    processed = poll_once(client)

    assert processed == 0
