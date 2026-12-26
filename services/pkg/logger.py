"""Structured JSON logger with correlation ID support."""

import json
import logging
import sys
from typing import Any, Dict


class CorrelationFilter(logging.Filter):
    """Injects the current correlation ID and service name into every log record."""

    def __init__(self, service_name: str):
        super().__init__()
        self.service_name = service_name

    def filter(self, record: logging.LogRecord) -> bool:
        record.correlation_id = getattr(record, "correlation_id", "-")
        record.service = self.service_name
        return True


class JsonFormatter(logging.Formatter):
    """Emits each log record as a single JSON object."""

    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "timestamp": self.formatTime(record),
            "service": getattr(record, "service", "-"),
            "level": record.levelname,
            "correlation_id": getattr(record, "correlation_id", "-"),
            "message": record.getMessage(),
        }
        return json.dumps(payload)


def configure_logging(service_name: str) -> logging.Logger:
    """Configure a JSON-structured logger for the given service."""
    handler = logging.StreamHandler(sys.stdout)
    handler.addFilter(CorrelationFilter(service_name))
    handler.setFormatter(JsonFormatter())

    logger = logging.getLogger(service_name)
    logger.setLevel(logging.INFO)
    logger.handlers = [handler]
    logger.propagate = False
    return logger
