from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="", extra="ignore")

    service_name: str = "catalog-service"
    environment: str = "local"

    # AWS / local emulation (LocalStack). No S3 here — catalog-service owns no
    # blobs, only the searchable metadata that references upload-service's
    # (and later transcoding-service's) S3 locations.
    aws_region: str = "eu-central-1"
    aws_endpoint_url: str | None = "http://localstack:4566"
    aws_access_key_id: str = "test"
    aws_secret_access_key: str = "test"

    dynamodb_table_name: str = "catalog-service-entries"

    # SQS — consumes upload-service's upload.created events. LocalStack account
    # id is always 000000000000, so the URL is predictable without a runtime
    # lookup, matching how table/bucket names are already hardcoded here.
    sqs_queue_url: str = "http://localstack:4566/000000000000/upload-events"

    # SQS — consumes transcoding-service's transcoding.completed/.failed
    # events (own subscriber queue on the transcoding-events SNS topic, not
    # shared with notification-service's queue on the same topic).
    transcoding_events_queue_url: str = (
        "http://localstack:4566/000000000000/catalog-service-transcoding-events"
    )

    sqs_wait_time_seconds: int = 20

    # OpenTelemetry
    otel_exporter_otlp_endpoint: str = "http://jaeger:4317"
    otel_metrics_port: int = 9464


settings = Settings()
