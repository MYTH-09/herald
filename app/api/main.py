from fastapi import FastAPI

app = FastAPI(title="Herald API", description="Backend API for Herald", version="0.1.0")


@app.get("/healthz")
async def health_check():
    return {"status": "ok"}
