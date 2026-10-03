from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from catalog_service.api.routes.catalog import router as catalog_router
from catalog_service.api.routes.health import router as health_router
from catalog_service.config import settings
from catalog_service.telemetry import setup_telemetry

app = FastAPI(title=settings.service_name)

setup_telemetry(app)

# Wildcard is deliberate: this is a local-only dev/thesis environment with no
# real users, and the frontend calls this API directly from the browser
# (not through a gateway). Tighten to an explicit origin list before any
# real deployment.
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

app.include_router(health_router)
app.include_router(catalog_router)
