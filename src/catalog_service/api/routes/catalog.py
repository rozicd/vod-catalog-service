from fastapi import APIRouter, HTTPException, Query, status

from catalog_service.schemas import CatalogEntry, CatalogListResponse
from catalog_service.services import catalog as catalog_service

router = APIRouter(prefix="/catalog", tags=["catalog"])


@router.get("", response_model=CatalogListResponse)
def list_entries(
    tag: str | None = None,
    q: str | None = None,
    limit: int = Query(50, le=100),
    cursor: str | None = None,
) -> CatalogListResponse:
    try:
        entries, next_cursor = catalog_service.list_entries(tag=tag, q=q, limit=limit, cursor=cursor)
    except catalog_service.CatalogStorageError as exc:
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc)) from exc
    return CatalogListResponse(items=entries, next_cursor=next_cursor)


@router.get("/{upload_id}", response_model=CatalogEntry)
def get_entry(upload_id: str) -> CatalogEntry:
    try:
        entry = catalog_service.get_entry(upload_id)
    except catalog_service.CatalogStorageError as exc:
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc)) from exc
    if entry is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="catalog entry not found")
    return entry
