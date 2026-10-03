from datetime import datetime

from pydantic import BaseModel


class MediaAssetRef(BaseModel):
    s3_bucket: str
    s3_key: str
    content_type: str


class RenditionRef(MediaAssetRef):
    resolution: str


class CatalogEntry(BaseModel):
    """catalog-service's own browsable/searchable view of one piece of
    content — populated from upload-service's and transcoding-service's
    events, not by reading their tables directly."""

    upload_id: str
    title: str
    description: str | None
    tags: list[str]
    content: MediaAssetRef
    thumbnail: MediaAssetRef
    availability_status: str
    renditions: list[RenditionRef] = []
    created_at: datetime


class CatalogListResponse(BaseModel):
    items: list[CatalogEntry]
    next_cursor: str | None
