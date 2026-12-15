import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import KafkaError, KafkaException, Message, Producer

logger = logging.getLogger(__name__)


class KafkaEventProducer:
    def __init__(
        self,
        bootstrap_servers: str | None = None,
        topic: str = "notes_events",
    ) -> None:
        servers = bootstrap_servers or os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            "localhost:9092",
        )
        self.topic = topic
        self.producer = Producer({"bootstrap.servers": servers})

    def _delivery_callback(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            logger.error(
                "Failed to deliver event to topic '%s': %s",
                self.topic,
                err,
            )
        else:
            logger.debug(
                "Event delivered to %s [%d] at offset %d",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )

    def publish_event(
        self,
        event_type: str,
        entity_id: int | str,
        user_id: int | str,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        event: dict[str, Any] = {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "entity_id": entity_id,
            "user_id": user_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "payload": payload if payload is not None else {},
        }

        try:
            encoded_value = json.dumps(event, default=str).encode("utf-8")
            self.producer.produce(
                topic=self.topic,
                key=str(entity_id).encode("utf-8"),
                value=encoded_value,
                on_delivery=self._delivery_callback,
            )
            remaining = self.producer.flush(timeout=10.0)
            if remaining > 0:
                logger.error(
                    "Kafka flush timed out: %d message(s) still undelivered to '%s'",
                    remaining,
                    self.topic,
                )
        except (BufferError, KafkaException, TypeError, ValueError):
            logger.exception(
                "Error publishing event '%s' (entity_id=%s) to topic '%s'",
                event_type,
                entity_id,
                self.topic,
            )
            raise

        return event