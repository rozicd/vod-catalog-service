from functools import lru_cache

import boto3
from botocore.config import Config

from catalog_service.config import settings

# Fail fast: this is used on the /health/ready path, which must not hang for
# boto3's much longer default timeouts if DynamoDB is unreachable.
_DYNAMODB_BOTO_CONFIG = Config(connect_timeout=2, read_timeout=2, retries={"max_attempts": 1})

# The SQS client long-polls (WaitTimeSeconds, up to 20s) in the worker's
# receive_message calls — a 2s read timeout like DynamoDB's would abort the
# poll itself, not just a slow request. Give it enough headroom for the
# longest configured wait plus a margin.
_SQS_BOTO_CONFIG = Config(connect_timeout=5, read_timeout=settings.sqs_wait_time_seconds + 5, retries={"max_attempts": 1})


@lru_cache
def get_dynamodb_resource():
    return boto3.resource(
        "dynamodb",
        region_name=settings.aws_region,
        endpoint_url=settings.aws_endpoint_url,
        aws_access_key_id=settings.aws_access_key_id,
        aws_secret_access_key=settings.aws_secret_access_key,
        config=_DYNAMODB_BOTO_CONFIG,
    )


@lru_cache
def get_sqs_client():
    return boto3.client(
        "sqs",
        region_name=settings.aws_region,
        endpoint_url=settings.aws_endpoint_url,
        aws_access_key_id=settings.aws_access_key_id,
        aws_secret_access_key=settings.aws_secret_access_key,
        config=_SQS_BOTO_CONFIG,
    )
