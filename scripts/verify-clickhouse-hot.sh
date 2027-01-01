#!/usr/bin/env bash
# Step 4 — ClickHouse Hot 영역 자동 적재 및 EUC-KR 바이트 오프셋 슬라이싱 검증 스크립트
#
# 사용법:
#   ./scripts/verify-clickhouse-hot.sh [clickhouse_http_url] [user] [password]
# 예시:
#   ./scripts/verify-clickhouse-hot.sh
#   ./scripts/verify-clickhouse-hot.sh http://oksusu-swamp:8123 fep_admin fep_admin

set -euo pipefail

CH_URL="${1:-${CLICKHOUSE_URL:-http://localhost:8123}}"
CH_USER="${2:-${CLICKHOUSE_USER:-fep_admin}}"
CH_PASS="${3:-${CLICKHOUSE_PASSWORD:-fep_admin}}"
CH_URL="${CH_URL%/}"

ch_query() {
  local sql="$1"
  curl -fsS -u "${CH_USER}:${CH_PASS}" "${CH_URL}/" --data-binary "$sql"
}

echo "=================================================="
echo " ClickHouse Hot Tier Verification (${CH_URL})"
echo "=================================================="

echo ""
echo "[1] Ping 확인:"
PING_RES="$(curl -fsS "${CH_URL}/ping")"
echo "  -> ${PING_RES}"

echo ""
echo "[2] 메모리 / 캐시 경량 튜닝 확인:"
ch_query "SELECT name, value FROM system.server_settings WHERE name IN ('mark_cache_size', 'max_server_memory_usage', 'max_concurrent_queries', 'background_pool_size') ORDER BY name FORMAT PrettyCompact"

echo ""
echo "[3] 적재 건수 및 방향별 집계 (fep_logs.tx_log_hot):"
ch_query "SELECT direction, interface_id, response_code, count() AS cnt, round(avgIf(elapsed_ms, elapsed_ms >= 0), 1) AS avg_ms FROM fep_logs.tx_log_hot GROUP BY direction, interface_id, response_code ORDER BY cnt DESC FORMAT PrettyCompact"

echo ""
echo "[4] EUC-KR 바이트 오프셋 슬라이싱 Schema-on-Read 최신 10건 (fep_logs.v_tx_log_decoded):"
ch_query "SELECT event_time, direction, guid, interface_id, response_code, elapsed_ms, payload_size, customer_name, amount, memo FROM fep_logs.v_tx_log_decoded ORDER BY event_time DESC LIMIT 10 FORMAT PrettyCompact"

echo ""
echo "[5] 원문 저장 압축률 확인 (ZSTD(3) on raw_payload):"
ch_query "SELECT name AS column, formatReadableSize(data_uncompressed_bytes) AS raw_size, formatReadableSize(data_compressed_bytes) AS compressed_size, round(data_uncompressed_bytes / nullIf(data_compressed_bytes, 0), 2) AS ratio FROM system.columns WHERE database = 'fep_logs' AND table = 'tx_log_hot' AND name = 'raw_payload' FORMAT PrettyCompact"

echo ""
echo "ClickHouse Hot 검증 완료."
