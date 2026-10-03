import pytest
from moto import mock_aws

from catalog_service.clients.aws import get_dynamodb_resource, get_sqs_client
from catalog_service.config import settings


@pytest.fixture
def dynamodb_table():
    # moto intercepts boto3 calls by pattern-matching real AWS endpoints —
    # a client built with settings.aws_endpoint_url (LocalStack) bypasses
    # that and makes a real, hanging network call. Clear it for the
    # duration of the test, and clear the cached clients since they're
    # lru_cache'd singletons that may have been built with the real URL.
    # mock_aws() patches all AWS services while active, not just DynamoDB, so
    # a test that also needs SQS (see sqs_queue below) can use both fixtures
    # together within the same mocked context.
    original_endpoint_url = settings.aws_endpoint_url
    settings.aws_endpoint_url = None
    get_dynamodb_resource.cache_clear()
    get_sqs_client.cache_clear()

    with mock_aws():
        resource = get_dynamodb_resource()
        table = resource.create_table(
            TableName=settings.dynamodb_table_name,
            AttributeDefinitions=[{"AttributeName": "upload_id", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "upload_id", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
        table.wait_until_exists()
        yield table

    settings.aws_endpoint_url = original_endpoint_url
    get_dynamodb_resource.cache_clear()
    get_sqs_client.cache_clear()


@pytest.fixture
def sqs_queue(dynamodb_table):
    # Depends on dynamodb_table for the shared mock_aws() context/endpoint-url
    # swap, not for the table itself — a test using this fixture typically
    # needs both (the worker reads from SQS and writes to DynamoDB).
    client = get_sqs_client()
    response = client.create_queue(QueueName="upload-events")
    queue_url = response["QueueUrl"]
    original_queue_url = settings.sqs_queue_url
    settings.sqs_queue_url = queue_url

    # moto's receive_message genuinely sleeps for WaitTimeSeconds (it's not
    # simulated), so the real ~20s default would make every poll_once() test
    # take 20+ seconds. 0 keeps long-polling behavior in worker.py itself
    # (still the production default) while keeping tests fast.
    original_wait_time = settings.sqs_wait_time_seconds
    settings.sqs_wait_time_seconds = 0

    yield queue_url

    settings.sqs_queue_url = original_queue_url
    settings.sqs_wait_time_seconds = original_wait_time


@pytest.fixture
def transcoding_events_sqs_queue(dynamodb_table):
    # Mirrors sqs_queue, but for the separate transcoding-events queue/
    # worker_transcoding.py — the two are independent subscriber queues on
    # different SNS topics in reality, so tests keep them on independent
    # settings fields too, matching the code.
    client = get_sqs_client()
    response = client.create_queue(QueueName="catalog-service-transcoding-events")
    queue_url = response["QueueUrl"]
    original_queue_url = settings.transcoding_events_queue_url
    settings.transcoding_events_queue_url = queue_url

    original_wait_time = settings.sqs_wait_time_seconds
    settings.sqs_wait_time_seconds = 0

    yield queue_url

    settings.transcoding_events_queue_url = original_queue_url
    settings.sqs_wait_time_seconds = original_wait_time


@pytest.fixture
def make_upload_event():
    """Factory for a sample upload-service `upload.created` event payload,
    shared between the ingestion tests (test_catalog_service.py) and the
    worker's poll-loop tests (test_worker.py)."""

    def _make(upload_id: str = "u1", *, title: str = "Space Odyssey", tags: list[str] | None = None) -> dict:
        return {
            "event_type": "upload.created",
            "upload_id": upload_id,
            "title": title,
            "description": "a movie",
            "tags": tags if tags is not None else ["scifi", "classic"],
            "content": {
                "s3_bucket": "upload-service-media",
                "s3_key": f"{upload_id}/content/movie.mp4",
                "content_type": "video/mp4",
                "size_bytes": 123,
                "original_filename": "movie.mp4",
            },
            "thumbnail": {
                "s3_bucket": "upload-service-media",
                "s3_key": f"{upload_id}/thumbnail/thumb.jpg",
                "content_type": "image/jpeg",
                "is_default": False,
            },
            "created_at": "2026-08-27T21:18:27.961090Z",
        }

    return _make


@pytest.fixture
def make_transcoding_event():
    """Factory for a sample transcoding-service `transcoding.completed`/
    `.failed` event payload, shared between the ingestion tests
    (test_catalog_service.py) and the worker's poll-loop tests
    (test_worker_transcoding.py)."""

    def _make(upload_id: str = "u1", *, status: str = "completed", failure_reason: str | None = None) -> dict:
        return {
            "event_type": f"transcoding.{status}",
            "upload_id": upload_id,
            "status": status,
            "renditions": (
                [
                    {
                        "resolution": "1080p",
                        "s3_bucket": "upload-service-media",
                        "s3_key": f"{upload_id}/renditions/1080p/1080p.mp4",
                        "content_type": "video/mp4",
                    },
                    {
                        "resolution": "720p",
                        "s3_bucket": "upload-service-media",
                        "s3_key": f"{upload_id}/renditions/720p/720p.mp4",
                        "content_type": "video/mp4",
                    },
                ]
                if status == "completed"
                else []
            ),
            "failure_reason": failure_reason,
        }

    return _make
