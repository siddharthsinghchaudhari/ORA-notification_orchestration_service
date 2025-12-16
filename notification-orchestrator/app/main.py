# app/main.py

import logging
import uvicorn
import asyncio
from fastapi import FastAPI, Header, Request
from typing import Optional

from app.config import settings
from app.models import (
    NotificationRequest,
    ChannelStatus,
    APIResponse,
)
from app.idempotency import LRUCache
from app.queue.redis_queue import RedisQueue
from app.template_client import render_template

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("notification-orchestrator")

app = FastAPI(title="Notification Business Processor", version="0.1.0")

# Idempotency cache
id_cache = LRUCache(capacity=settings.IDENTITY_CACHE_SIZE)

# Redis queue
redis_queue = RedisQueue(settings.REDIS_URL)


@app.on_event("startup")
async def startup_event():
    logger.info("Notification orchestrator starting up")


@app.on_event("shutdown")
async def shutdown_event():
    await redis_queue.close()
    logger.info("Notification orchestrator shutting down")


@app.get("/healthz")
async def health():
    return {"status": "ok"}


@app.post("/api/v2/notification", response_model=APIResponse)
async def create_notification(
    request: Request,
    payload: NotificationRequest,
    accept_language: Optional[str] = Header(None, alias="accept-language"),
    lang_id: Optional[str] = Header(None, alias="lang-id"),
    correlation_id: str = Header(..., alias="x-notification-correlation-id"),
):
    event_code = payload.event_code
    requested_channels = list(payload.channels.keys())

    logger_ctx = {
        "correlation_id": correlation_id,
        "event_code": event_code,
    }
    logger.info("Received notification request", extra=logger_ctx)

    # 🔒 Idempotency check (LOGIC UNCHANGED)
    if id_cache.contains(correlation_id):
        logger.info("Duplicate request detected", extra=logger_ctx)
        return APIResponse(
            status=1,
            error="Duplicate correlation id",
        )

    if not requested_channels:
        return APIResponse(
            status=1,
            error="No channels provided in request body",
        )

    semaphore = asyncio.Semaphore(settings.CHANNEL_CONCURRENCY)

    async def process_channel(ch: str) -> ChannelStatus:
        async with semaphore:
            ch_ctx = {**logger_ctx, "channel": ch}
            logger.info("Processing channel", extra=ch_ctx)

            ch_req = payload.channels.get(ch)
            if not ch_req:
                err = f"Channel '{ch}' not found in payload"
                logger.error(err, extra=ch_ctx)
                return ChannelStatus(channel=ch, topic="", enqueued=False, error=err)

            # Template rendering
            try:
                tmpl_resp = await render_template(
                    ch_req.template_name,
                    ch_req.variables,
                    accept_language or payload.language or lang_id,
                )
            except Exception as e:
                logger.exception("Template rendering failed", extra=ch_ctx)
                return ChannelStatus(channel=ch, topic="", enqueued=False, error=str(e))

            queue_key = f"{event_code}:{ch}"
            queue_name = settings.QUEUE_STREAMS.get(queue_key) or f"queue:{ch}:{event_code}"

            outgoing = {
                "correlation_id": correlation_id,
                "event_code": event_code,
                "channel": ch,
                "recipient": ch_req.recipient,
                "subject": getattr(tmpl_resp, "subject", None),
                "body": tmpl_resp.body,
                "metadata": ch_req.metadata or {},
            }

            try:
                await redis_queue.enqueue(queue_name, outgoing)
            except Exception as e:
                logger.exception("Redis enqueue failed", extra=ch_ctx)
                return ChannelStatus(
                    channel=ch,
                    topic=queue_name,
                    enqueued=False,
                    error=str(e),
                )

            return ChannelStatus(channel=ch, topic=queue_name, enqueued=True)

    tasks = [asyncio.create_task(process_channel(ch)) for ch in requested_channels]
    channel_statuses = await asyncio.gather(*tasks)

    # Save idempotency result (UNCHANGED)
    id_cache.set(
        correlation_id,
        {"statuses": [s.dict() for s in channel_statuses]},
    )

    # 🔎 Detect any failure
    failed = [s for s in channel_statuses if not s.enqueued]

    if failed:
        error_msg = failed[0].error or "Notification processing failed"
        logger.error("Notification failed", extra={**logger_ctx, "error": error_msg})
        return APIResponse(
            status=1,
            error=error_msg,
        )

    logger.info(
        "Notification enqueued successfully",
        extra={**logger_ctx, "statuses": [s.dict() for s in channel_statuses]},
    )

    return APIResponse(
        status=0,
        error=None,
    )


if __name__ == "__main__":
    uvicorn.run("app.main:app", host="0.0.0.0", port=8000, reload=True)
