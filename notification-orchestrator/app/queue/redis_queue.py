import json
import logging
from typing import Dict, Any
import redis.asyncio as redis

logger = logging.getLogger(__name__)

# class RedisQueueProducer:
#     def __init__(self, redis_url: str):
#         self.client = redis.from_url(
#             redis_url,
#             decode_responses=True,
#             socket_connect_timeout=5,
#             socket_timeout=5,
#         )

#     async def publish(self, stream: str, payload: Dict[str, Any]) -> str:
#         message_id = await self.client.xadd(
#             name=stream,
#             fields={"data": json.dumps(payload)},
#         )
#         logger.info(
#             "Message enqueued to Redis stream",
#             extra={"stream": stream, "message_id": message_id},
#         )
#         return message_id

#     async def close(self):
#         await self.client.close()


class RedisQueue:
    def __init__(self, redis_url: str):
        self.client = redis.from_url(
            redis_url,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
        )

    async def enqueue(self, stream: str, payload: Dict[str, Any]) -> str:
        message_id = await self.client.xadd(
            name=stream,
            fields={"data": json.dumps(payload)},
        )
        logger.info(
            "Message enqueued to Redis stream",
            extra={"stream": stream, "message_id": message_id},
        )
        return message_id

    async def close(self):
        await self.client.close()
