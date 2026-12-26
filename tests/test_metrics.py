"""Tests for the RED metrics module (no Redis/Postgres required).
Run: python3 tests/test_metrics.py
"""

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from services.pkg.metrics import (
    REQUEST_COUNT,
    REQUEST_DURATION,
    ERROR_COUNT,
    metrics_endpoint,
)


def test_metrics_endpoint_returns_prometheus_format():
    """metrics_endpoint() returns text in Prometheus exposition format."""
    response = metrics_endpoint()
    assert response.status_code == 200
    assert "text/plain" in response.media_type
    body = response.body.decode("utf-8")
    # Prometheus exposition format uses HELP/TYPE lines.
    assert "# HELP" in body or "# TYPE" in body or body.strip() == ""
    print("✅ Metrics endpoint returns Prometheus format")


def test_request_count_labels():
    """REQUEST_COUNT accepts the expected label dimensions."""
    REQUEST_COUNT.labels(
        service="test-svc",
        endpoint="/api/test",
        method="GET",
        status="200",
    ).inc()
    print("✅ REQUEST_COUNT accepts service/endpoint/method/status labels")


def test_request_duration_labels():
    """REQUEST_DURATION observes with expected labels."""
    REQUEST_DURATION.labels(
        service="test-svc",
        endpoint="/api/test",
        method="GET",
    ).observe(0.05)
    print("✅ REQUEST_DURATION accepts service/endpoint/method labels")


def test_error_count_labels():
    """ERROR_COUNT accepts service/endpoint/method/error_type labels."""
    ERROR_COUNT.labels(
        service="test-svc",
        endpoint="/api/test",
        method="GET",
        error_type="client_error",
    ).inc()
    print("✅ ERROR_COUNT accepts service/endpoint/method/error_type labels")


def main():
    test_metrics_endpoint_returns_prometheus_format()
    test_request_count_labels()
    test_request_duration_labels()
    test_error_count_labels()
    print("\n✅ All metrics tests PASSED")


if __name__ == "__main__":
    main()
