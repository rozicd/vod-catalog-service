import json
import logging
import signal
import time
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError

from catalog_service.clients.aws import get_sqs_client
from catalog_service.config import settings
from catalog_service.services.catalog import CatalogStorageError, ingest_transcoding_event
from catalog_service.telemetry import setup_telemetry

logger = logging.getLogger(__name__)

_shutdown = False


def poll_once(sqs_client) -> int:
    """Long-poll for one batch of messages and process each. Returns the
    number of messages received, so the caller can loop on it. Separate
    process/container from worker.py (own subscriber queue on the
    transcoding-events SNS topic) — same reasoning as having two independent
    workers at all: "transcoding-events consumer down" should be a distinct,
    independently-injectable fault from "upload-events consumer down"."""
    response = sqs_client.receive_message(
        QueueUrl=settings.transcoding_events_queue_url,
        MaxNumberOfMessages=10,
        WaitTimeSeconds=settings.sqs_wait_time_seconds,
    )
    messages = response.get("Messages", [])
    for message in messages:
        _process_message(sqs_client, message)
    return len(messages)


def _process_message(sqs_client, message: dict[str, Any]) -> None:
    message_id = message.get("MessageId")
    try:
        event = json.loads(message["Body"])
        ingest_transcoding_event(event)
    except (json.JSONDecodeError, KeyError, CatalogStorageError):
        # Don't delete: the message becomes visible again after the queue's
        # visibility timeout and is retried, up to the queue's
        # maxReceiveCount redrive policy before landing on the DLQ. This is
        # also how the "entry not found yet" race in ingest_transcoding_event
        # resolves itself — the message just gets retried until
        # upload.created has been ingested.
        logger.exception("failed to process message %s; leaving for redelivery", message_id)
        return

    try:
        sqs_client.delete_message(
            QueueUrl=settings.transcoding_events_queue_url, ReceiptHandle=message["ReceiptHandle"]
        )
    except (BotoCoreError, ClientError):
        logger.exception("failed to delete message %s after successful processing", message_id)


def _request_shutdown(signum, frame) -> None:
    global _shutdown
    logger.info("received signal %s, shutting down after current poll", signum)
    _shutdown = True


def main() -> None:
    signal.signal(signal.SIGTERM, _request_shutdown)
    signal.signal(signal.SIGINT, _request_shutdown)

    setup_telemetry()
    sqs_client = get_sqs_client()
    logger.info("catalog-service transcoding-events worker started, polling %s", settings.transcoding_events_queue_url)
    while not _shutdown:
        try:
            poll_once(sqs_client)
        except (BotoCoreError, ClientError):
            # Same fix as worker.py: a transient AWS-side failure must not
            # kill the whole process — see its CLAUDE.md/SQS-WORKER-SETUP.md
            # at the repo root for why.
            logger.exception("poll_once failed, backing off before retrying")
            time.sleep(5)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
