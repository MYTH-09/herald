from fastapi import FastAPI

from app.api.dead_letters import router as dead_letters_router
from app.api.debug import router as debug_router
from app.api.notifications import router as notifications_router

app = FastAPI(
    title="Herald API",
    description="Backend API for Herald",
    version="0.1.0",
)

app.include_router(notifications_router)
app.include_router(dead_letters_router)
app.include_router(debug_router)


@app.get("/healthz")
async def health_check():
    return {"ok": True}
