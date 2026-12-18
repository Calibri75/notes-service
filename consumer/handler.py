from __future__ import annotations

import json
import logging
from typing import Any

logger = logging.getLogger("consumer.handler")


def _extract_raw_payload(message: Any) -> bytes | str | None:
    if isinstance(message, (bytes, bytearray, memoryview, str)):
        return bytes(message) if isinstance(message, (bytearray, memoryview)) else message

    if hasattr(message, "value") and callable(message.value):
        return message.value()

    if hasattr(message, "value"):
        return message.value

    if isinstance(message, dict) and "value" in message:
        return message["value"]

    return None


def _decode_payload(raw: bytes | str | None) -> str | None:
    if raw is None:
        logger.error("Invalid message payload: payload is None")
        return None

    if isinstance(raw, str):
        text = raw
    elif isinstance(raw, bytes):
        if len(raw) == 0:
            logger.error("Invalid message payload: empty bytes")
            return None
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            logger.error("Failed to decode message payload as UTF-8: %s", exc)
            return None
    else:
        logger.error("Unsupported message payload type: %s", type(raw).__name__)
        return None

    if not text.strip():
        logger.error("Invalid message payload: blank string")
        return None

    return text


def _extract_entity_id(data: dict[str, Any]) -> Any:
    if "entity_id" in data and data["entity_id"] is not None and data["entity_id"] != "":
        return data["entity_id"]

    nested_payload = data.get("payload")
    if isinstance(nested_payload, dict):
        for key in ("entity_id", "note_id", "reminder_id", "user_id", "id"):
            if key in nested_payload and nested_payload[key] is not None and nested_payload[key] != "":
                return nested_payload[key]

    for key in ("note_id", "reminder_id", "id"):
        if key in data and data[key] is not None and data[key] != "":
            return data[key]

    return None


def handle_message(message: Any) -> bool:
    raw = _extract_raw_payload(message)
    text = _decode_payload(raw)
    if text is None:
        return False

    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        logger.error("Invalid JSON in Kafka message: %s | raw=%r", exc, raw)
        return False

    if not isinstance(parsed, dict):
        logger.error(
            "Invalid Kafka message structure: expected JSON object, got %s",
            type(parsed).__name__,
        )
        return False

    event_type = parsed.get("event_type")
    if not isinstance(event_type, str) or not event_type.strip():
        logger.error("Missing or invalid 'event_type' in Kafka message: %r", parsed)
        return False

    entity_id = _extract_entity_id(parsed)
    if entity_id is None:
        logger.error("Missing 'entity_id' in Kafka message: %r", parsed)
        return False

    logger.info(
        "Handled Kafka event: event_type=%s entity_id=%s",
        event_type.strip(),
        entity_id,
    )
    return True