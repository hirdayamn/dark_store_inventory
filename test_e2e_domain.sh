#!/bin/bash
# ============================================================================
# E2E Test Script for Blinkut via Clean Domain (nginx reverse proxy)
#
# Prerequisites:
#   - nginx running on VPS with reverse proxy routes for /api/*
#   - DNS resolves ct3f2.aiccloud.online to VPS IP
#   - All 6 Docker containers running
#
# Usage:
#   bash test_e2e_domain.sh
#
# Set DOMAIN if not ct3f2.aiccloud.online:
#   DOMAIN=your-domain.com bash test_e2e_domain.sh
# ============================================================================

set -euo pipefail

DOMAIN="${DOMAIN:-ct3f2.aiccloud.online}"
SCHEME="${SCHEME:-http}"   # Change to https once certbot SSL is working
BASE="${SCHEME}://${DOMAIN}"

FAIL=0
PASS=0

log_pass() { echo "✅ $1"; PASS=$((PASS+1)); }
log_fail() { echo "❌ $1"; FAIL=$((FAIL+1)); }
log_info() { echo "ℹ️  $1"; }

echo "============================================================"
echo "Blinkut E2E Test via Clean Domain"
echo "Target: $BASE"
echo "============================================================"

# ----------------------------------------------------------------------------
# 1. SSL / HTTPS check
# ----------------------------------------------------------------------------
echo ""
echo "--- 1. SSL / HTTPS Check ---"

if [ "$SCHEME" = "https" ]; then
    STATUS=$(curl -s -o /dev/null -w "%{http_code}" --max-time 10 "$BASE/health" || true)
    if [ "$STATUS" = "200" ]; then
        log_pass "HTTPS health check returned $STATUS"
    else
        log_fail "HTTPS health check returned $STATUS (expected 200)"
    fi
else
    log_info "Skipping HTTPS test (SCHEME=http). Run with SCHEME=https after certbot."
fi

# ----------------------------------------------------------------------------
# 2. Health checks via nginx for all services
# ----------------------------------------------------------------------------
echo ""
echo "--- 2. Health Checks via Nginx ---"

# Gateway (root)
STATUS=$(curl -s -o /dev/null -w "%{http_code}" --max-time 10 "$BASE/health" || true)
if [ "$STATUS" = "200" ]; then
    log_pass "Gateway /health → $STATUS"
else
    log_fail "Gateway /health → $STATUS (expected 200)"
fi

# Catalog via /api/stores/
STATUS=$(curl -s -o /dev/null -w "%{http_code}" --max-time 10 "$BASE/api/stores/store-1/products" || true)
if [ "$STATUS" = "200" ]; then
    log_pass "Catalog /api/stores/store-1/products → $STATUS"
else
    log_fail "Catalog /api/stores/store-1/products → $STATUS (expected 200)"
fi

# Checkout health via /api/orders (checkout service)
STATUS=$(curl -s -o /dev/null -w "%{http_code}" --max-time 10 "$BASE/api/orders/test-order-123" || true)
if [ "$STATUS" = "404" ] || [ "$STATUS" = "200" ]; then
    log_pass "Checkout /api/orders/... → $STATUS (service reachable)"
else
    log_fail "Checkout /api/orders/... → $STATUS (expected 200 or 404)"
fi

# Payment webhook endpoint reachable
STATUS=$(curl -s -o /dev/null -w "%{http_code}" --max-time 10 -X POST "$BASE/api/payments/webhook" || true)
if [ "$STATUS" = "401" ] || [ "$STATUS" = "400" ]; then
    log_pass "Payment webhook endpoint reachable → $STATUS (auth required, expected)"
else
    log_fail "Payment webhook endpoint → $STATUS (expected 401/400)"
fi

# Notification eval setup (requires JSON body)
STATUS=$(curl -s -o /dev/null -w "%{http_code}" --max-time 10 -X POST "$BASE/api/eval/setup" \
  -H "Content-Type: application/json" \
  -d '{"store_id":"health-check","product_id":"health-check","stock":1,"users":[{"id":"hc"}]}' || true)
if [ "$STATUS" = "200" ] || [ "$STATUS" = "422" ]; then
    log_pass "Notification /api/eval/setup → $STATUS (service reachable; 422 means validation but service is up)"
else
    log_fail "Notification /api/eval/setup → $STATUS (expected 200/422)"
fi

# ----------------------------------------------------------------------------
# 3. Full E2E Flow
# ----------------------------------------------------------------------------
echo ""
echo "--- 3. Full E2E Flow (reserve → checkout → payment webhook → order) ---"

# 3a. Seed stock via eval setup
log_info "Seeding stock via /api/eval/setup..."
EVAL_RESP=$(curl -s -X POST "$BASE/api/eval/setup" \
  -H "Content-Type: application/json" \
  -d '{"store_id":"store-e2e","product_id":"product-e2e","stock":50,"users":[{"id":"user-e2e"}]}' \
  --max-time 10) || true

if echo "$EVAL_RESP" | grep -q '"id"'; then
    log_pass "Eval setup returned user token"
else
    log_fail "Eval setup failed: $EVAL_RESP"
fi

# 3b. Check catalog
log_info "Checking catalog..."
CATALOG_RESP=$(curl -s "$BASE/api/stores/store-e2e/products" --max-time 10 || true)
if echo "$CATALOG_RESP" | grep -q '"product_id"'; then
    log_pass "Catalog returned products"
else
    log_fail "Catalog returned: $CATALOG_RESP"
fi

# 3c. Reserve stock
log_info "Reserving stock..."
RESERVE_RESP=$(curl -s -X POST "$BASE/api/cart/reserve" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: res-domain-$(date +%s)" \
  -d '{"store_id":"store-e2e","product_id":"product-e2e","qty":1}' \
  --max-time 10) || true

if echo "$RESERVE_RESP" | grep -q '"reservation_id"'; then
    RES_ID=$(echo "$RESERVE_RESP" | grep -o '"reservation_id":"[^"]*"' | cut -d'"' -f4)
    log_pass "Reserve created: $RES_ID"
else
    log_fail "Reserve failed: $RESERVE_RESP"
    RES_ID=""
fi

# 3d. Checkout (requires Idempotency-Key)
if [ -n "${RES_ID:-}" ]; then
    log_info "Running checkout..."
    CHECKOUT_RESP=$(curl -s -X POST "$BASE/api/checkout" \
      -H "Content-Type: application/json" \
      -H "Idempotency-Key: chk-domain-$(date +%s)" \
      -d "{\"reservation_id\":\"$RES_ID\"}" \
      --max-time 35) || true

    if echo "$CHECKOUT_RESP" | grep -q '"id"'; then
        ORDER_ID=$(echo "$CHECKOUT_RESP" | grep -o '"id":"[^"]*"' | cut -d'"' -f4)
        ORDER_STATUS=$(echo "$CHECKOUT_RESP" | grep -o '"status":"[^"]*"' | cut -d'"' -f4)
        log_pass "Checkout returned: id=$ORDER_ID status=$ORDER_STATUS"
    else
        log_fail "Checkout failed: $CHECKOUT_RESP"
        ORDER_ID=""
    fi

    # 3e. Wait for payment webhook (1-10s delay + buffer)
    if [ -n "${ORDER_ID:-}" ]; then
        log_info "Waiting 20s for payment webhook..."
        sleep 20

        ORDER_RESP=$(curl -s "$BASE/api/orders/$ORDER_ID" --max-time 10 || true)
        if echo "$ORDER_RESP" | grep -q '"status"'; then
            FINAL_STATUS=$(echo "$ORDER_RESP" | grep -o '"status":"[^"]*"' | cut -d'"' -f4)
            log_pass "Order $ORDER_ID status: $FINAL_STATUS"
            if [ "$FINAL_STATUS" = "CONFIRMED" ]; then
                log_pass "E2E: Order CONFIRMED via payment webhook"
            elif [ "$FINAL_STATUS" = "CANCELLED" ]; then
                log_info "E2E: Order CANCELLED (payment may have failed - check webhook logs)"
            else
                log_info "E2E: Order still $FINAL_STATUS (webhook may be delayed)"
            fi
        else
            log_fail "Order status check failed: $ORDER_RESP"
        fi
    fi
fi

# ----------------------------------------------------------------------------
# 4. Idempotency check
# ----------------------------------------------------------------------------
echo ""
echo "--- 4. Idempotency Check ---"

if [ -n "${RES_ID:-}" ]; then
    IDEM1=$(curl -s -X POST "$BASE/api/checkout" \
      -H "Content-Type: application/json" \
      -H "Idempotency-Key: idem-test-1" \
      -d '{"reservation_id":"res-idem-1"}' \
      --max-time 10) || true

    IDEM2=$(curl -s -X POST "$BASE/api/checkout" \
      -H "Content-Type: application/json" \
      -H "Idempotency-Key: idem-test-1" \
      -d '{"reservation_id":"res-idem-1"}' \
      --max-time 10) || true

    if [ "$IDEM1" = "$IDEM2" ]; then
        log_pass "Idempotent replay returns identical response"
    else
        log_fail "Idempotency mismatch: $IDEM1 vs $IDEM2"
    fi
else
    log_info "Skipping idempotency test (no reservation from earlier step)"
fi

# ----------------------------------------------------------------------------
# Summary
# ----------------------------------------------------------------------------
echo ""
echo "============================================================"
echo "Summary: $PASS passed, $FAIL failed"
echo "============================================================"

if [ "$FAIL" -gt 0 ]; then
    echo ""
    echo "Troubleshooting tips:"
    echo "  1. Check nginx config: nginx -T | grep location"
    echo "  2. Check container logs: docker compose -f deploy/docker-compose.yml logs"
    echo "  3. Verify DNS: nslookup $DOMAIN"
    echo "  4. For HTTPS: run certbot --nginx -d $DOMAIN"
    exit 1
else
    echo "All checks passed!"
    exit 0
fi
