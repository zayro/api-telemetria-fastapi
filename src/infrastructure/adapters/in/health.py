import asyncio

from fastapi import APIRouter, Request
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from starlette.responses import JSONResponse, Response

from src.infrastructure.config.telemetry import structured_log

router = APIRouter()


@router.get("/metrics", include_in_schema=False)
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/health/live", include_in_schema=False)
def live(request: Request):
    return {"status": "UP", "service": request.app.title}


@router.get("/health/ready", include_in_schema=False)
async def ready(request: Request):
    app = request.app
    if not app.state.ready:
        return JSONResponse(
            status_code=503,
            content={"status": "DOWN", "service": request.app.title},
        )

    try:
        async with app.state.pool.connection() as conn:
            await conn.execute("SELECT 1")
        await app.state.redis.ping()
        topics = await asyncio.wait_for(
            app.state.kafka_admin.describe_topics([app.state.kafka_topic]),
            timeout=3,
        )
        if not topics or topics[0].get("error_code") or not topics[0].get("partitions"):
            raise RuntimeError("Kafka topic unavailable")
    except Exception as exc:
        structured_log(app.state.logger, "readiness_check_failed", error=str(exc))
        return JSONResponse(
            status_code=503,
            content={"status": "DOWN", "service": request.app.title},
        )
    return {"status": "UP", "service": request.app.title}
