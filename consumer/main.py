import logging
import os
import signal

from confluent_kafka import Consumer, KafkaError

from consumer.handler import handle_message

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("notes_consumer")

running = True


def _handle_shutdown(signum, frame) -> None:
    global running
    logger.info("Received signal %s, shutting down consumer...", signum)
    running = False


def main() -> None:
    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "notes_events")

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "notes-consumer-group",
            "auto.offset.reset": "earliest",
        }
    )

    consumer.subscribe([topic])
    logger.info("Consumer started. Subscribed to topic '%s'", topic)

    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka consumer error: %s", msg.error())
                continue

            handle_message(msg.value())
    finally:
        consumer.close()
        logger.info("Consumer closed cleanly.")


if __name__ == "__main__":
    main()