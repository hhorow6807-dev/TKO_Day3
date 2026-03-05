"""
Live Fraud Queue — Databricks App entry point.

FastAPI backend serves the React SPA from frontend/dist/.
API routes live under /api/.
"""
import os
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse

from server.routes.fraud import router as fraud_router

app = FastAPI(title="TKO Live Fraud Queue", docs_url="/api/docs")

app.include_router(fraud_router, prefix="/api")

# Serve compiled React frontend
_frontend = os.path.join(os.path.dirname(__file__), "frontend", "dist")
if os.path.exists(_frontend):
    app.mount("/assets", StaticFiles(directory=os.path.join(_frontend, "assets")), name="assets")

    @app.get("/{full_path:path}")
    async def serve_spa(full_path: str):
        return FileResponse(os.path.join(_frontend, "index.html"))
