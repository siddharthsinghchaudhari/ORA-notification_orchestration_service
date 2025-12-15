import asyncio
import json
import logging
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

# This file provides KafkaProducerWrapper that uses aiokafka.
# In tests you will mock the wrapper's `publish` method.

class KafkaProducerWrapper:
    def __init__(self, bootstrap_servers: List[str], loop: Optional[asyncio.AbstractEventLoop] = None):
        self.bootstrap_servers = bootstrap_servers
        self.loop = loop or asyncio.get_event_loop()
        self.producer = None
        self._started = False

    async def start(self):
        # Lazy import so tests can avoid aiokafka dependency if mocking
        try:
            from aiokafka import AIOKafkaProducer
        except Exception as e:
            raise RuntimeError("aiokafka is required for real Kafka producer") from e

        if self._started:
            return
        self.producer = AIOKafkaProducer(bootstrap_servers=self.bootstrap_servers, loop=self.loop)
        await self.producer.start()
        self._started = True
        logger.info("Kafka producer started", extra={"brokers": self.bootstrap_servers})

    async def stop(self):
        if self.producer and self._started:
            await self.producer.stop()
            self._started = False
            logger.info("Kafka producer stopped")

    async def publish(self, topic: str, key: Optional[bytes], payload: Dict[str, Any]) -> None:
        if not self._started:
            await self.start()
        # Serialize payload
        value = json.dumps(payload).encode("utf-8")
        # aiokafka send_and_wait
        await self.producer.send_and_wait(topic, value=value, key=key)
        logger.debug("Published to kafka", extra={"topic": topic, "payload": payload})
