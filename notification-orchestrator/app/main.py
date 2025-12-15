import logging
import uvicorn
from fastapi import FastAPI, Header, HTTPException, Request, status, Depends
from typing import Optional, Dict, List
import asyncio

from app.config import settings
from app.models import NotificationRequest, NotificationResponse, ChannelStatus
from app.idempotency import LRUCache
# from app.kafka_producer import KafkaProducerWrapper
from app.queue.redis_queue import RedisQueue

from app.template_client import render_template

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("notification-orchestrator")

app = FastAPI(title="Notification Business Processor", version="0.1.0")

# Idempotency cache
id_cache = LRUCache(capacity=settings.IDENTITY_CACHE_SIZE)

# Kafka wrapper singleton
# kafka_producer = KafkaProducerWrapper(settings.KAFKA_BROKERS)
redis_queue = RedisQueue(settings.REDIS_URL)


@app.on_event("startup")
async def startup_event():
    # don't force start Kafka here for dev; start lazily on publish
    logger.info("Notification orchestrator starting up")

@app.on_event("shutdown")
async def shutdown_event():
    await redis_queue.close()
    logger.info("Notification orchestrator shutting down")

def parse_channels_header(channel_header: Optional[str]) -> List[str]:
    if not channel_header:
        return []
    # Accept multiple header values separated by comma or provided multiple times
    parts = [c.strip() for c in channel_header.split(",") if c.strip()]
    return parts

@app.get("/healthz")
async def health():
    return {"status": "ok"}

@app.post("/api/v2/notification", response_model=NotificationResponse)
async def create_notification(
    request: Request,
    payload: NotificationRequest,
    event_code: str = Header(..., alias="event-code"),
    accept_language: Optional[str] = Header(None, alias="accept-language"),
    lang_id: Optional[str] = Header(None, alias="lang-id"),
    channel: Optional[str] = Header(None, alias="channel"),
    correlation_id: str = Header(..., alias="x-notification-correlation-id")
):
    # Logging context
    logger_ctx = {"correlation_id": correlation_id, "event_code": event_code}
    logger.info("Received notification request", extra=logger_ctx)

    # Idempotency check
    if id_cache.contains(correlation_id):
        logger.info("Duplicate request detected (idempotent)", extra=logger_ctx)
        # In a real system we'd return stored response; here return a simple duplicate response
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Duplicate correlation id")

    channels = parse_channels_header(channel)
    if not channels and not payload.channels:
        raise HTTPException(status_code=400, detail="No channels requested")

    # Build list of channel processing tasks
    # If header channels present, prefer header list; else use payload.channels keys
    requested_channels = channels if channels else list(payload.channels.keys())

    # Concurrently process channels with limited concurrency
    semaphore = asyncio.Semaphore(settings.CHANNEL_CONCURRENCY)
    results = []

    async def process_channel(ch):
        async with semaphore:
            ch_ctx = {**logger_ctx, "channel": ch}
            logger.info("Processing channel", extra=ch_ctx)
            # Resolve channel request details from payload
            ch_req = payload.channels.get(ch)
            if ch_req is None:
                err = f"Channel '{ch}' not found in payload"
                logger.error(err, extra=ch_ctx)
                return ChannelStatus(channel=ch, topic="", enqueued=False, error=err)

            # Call template service
            try:
                tmpl_resp = await render_template(ch_req.template_name, ch_req.variables, accept_language or payload.language or lang_id)
            except Exception as e:
                logger.exception("Template service failed", extra=ch_ctx)
                return ChannelStatus(channel=ch, topic="", enqueued=False, error=str(e))

            # # Determine topic: event_code:channel -> lookup in settings.KAFKA_TOPICS
            # topic_key = f"{payload.event_code}:{ch}"
            # topic = settings.KAFKA_TOPICS.get(topic_key) if isinstance(settings.KAFKA_TOPICS, dict) else None
            # if not topic:
            #     # default fallback
            #     topic = f"{ch}.{payload.event_code}"


            queue_key = f"{payload.event_code}:{ch}"
            queue_name = settings.QUEUE_STREAMS.get(queue_key)

            if not queue_name:
                queue_name = f"queue:{ch}:{payload.event_code}"



            # Build payload
            outgoing = {
                "correlation_id": correlation_id,
                "event_code": payload.event_code,
                "channel": ch,
                "recipient": ch_req.recipient,
                "subject": getattr(tmpl_resp, "subject", None),
                "body": tmpl_resp.body,
                "metadata": ch_req.metadata or {}
            }

            # THEN enqueue
            try:
                await redis_queue.enqueue(queue_name, outgoing)
            except Exception as e:
                logger.exception("Redis enqueue failed", extra=ch_ctx)
                return ChannelStatus(channel=ch, topic=queue_name, enqueued=False, error=str(e))


            return ChannelStatus(channel=ch, topic=queue_name, enqueued=True)

    tasks = [asyncio.create_task(process_channel(ch)) for ch in requested_channels]
    channel_statuses = await asyncio.gather(*tasks)
    # mark idempotency as done
    id_cache.set(correlation_id, {"statuses": [s.dict() for s in channel_statuses]})
    response = NotificationResponse(correlation_id=correlation_id, event_code=payload.event_code, statuses=channel_statuses)
    logger.info("Notification enqueued for channels", extra={**logger_ctx, "statuses": [s.dict() for s in channel_statuses]})
    return response

if __name__ == "__main__":
    uvicorn.run("app.main:app", host="0.0.0.0", port=8000, reload=True)
