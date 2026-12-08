from fastapi import FastAPI

from app.api.notifications import router as notifications_router

app = FastAPI(
    title="Herald API",
    description="Backend API for Herald",
    version="0.1.0",
)

app.include_router(notifications_router)


@app.get("/healthz")
async def health_check():
    return {"ok": True}
