#!/usr/bin/env bash
# Step 5 — Cold 영역 (SeaweedFS S3 + Apache Iceberg + DuckDB 온디맨드 조회) 종합 검증 스크립트
#
# 사용법:
#   ./scripts/verify-cold-iceberg.sh [extra query_cold.py args...]
# 예시:
#   ./scripts/verify-cold-iceberg.sh
#   ./scripts/verify-cold-iceberg.sh --interface-id CARD_AUT --response-code 9001
#   ./scripts/verify-cold-iceberg.sh --guid VNF5T0000053 --limit 5

set -euo pipefail

CH_URL="${CLICKHOUSE_URL:-http://localhost:8123}"
CH_USER="${CLICKHOUSE_USER:-fep_admin}"
CH_PASS="${CLICKHOUSE_PASSWORD:-fep_admin}"

echo "=================================================="
echo " Cold Tier Verification (SeaweedFS + Iceberg + DuckDB)"
echo "=================================================="

echo ""
echo "[1] 컨테이너 상태 및 리소스 사용량 (seaweedfs / fep-cold-loader):"
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}" seaweedfs fep-cold-loader

echo ""
echo "[2] SeaweedFS S3(:8333) & Iceberg REST(:8181) 엔드포인트 응답 확인:"
S3_CODE="$(curl -s -o /dev/null -w "%{http_code}" "http://localhost:8333/" || echo "ERR")"
ICEBERG_CODE="$(curl -s -o /dev/null -w "%{http_code}" "http://localhost:8181/v1/config" || echo "ERR")"
echo "  -> SeaweedFS S3 (:8333)         : HTTP ${S3_CODE}"
echo "  -> Iceberg REST (:8181/v1/config): HTTP ${ICEBERG_CODE} (SigV4 인증 활성 시 401/403 정상)"

echo ""
echo "[3] fep-cold-loader 최근 마이크로배치 커밋 로그:"
docker logs --tail 10 fep-cold-loader

echo ""
echo "[4] DuckDB 온디맨드 Iceberg(ZSTD Parquet) 조회 및 EUC-KR 슬라이싱:"
docker exec fep-cold-loader python /app/query_cold.py "$@"

echo ""
echo "[5] Hot(ClickHouse) vs Cold(Iceberg) 적재 건수 비교:"
HOT_CNT="$(curl -fsS -u "${CH_USER}:${CH_PASS}" "${CH_URL}/" --data-binary "SELECT count() FROM fep_logs.tx_log_hot" 2>/dev/null | tr -d '[:space:]' || echo "N/A")"
COLD_CNT="$(docker exec fep-cold-loader python -c '
import os
from loader import ColdLoaderConfig, build_iceberg_catalog
cfg = ColdLoaderConfig()
tbl = build_iceberg_catalog(cfg).load_table((cfg.iceberg_namespace, cfg.iceberg_table))
print(tbl.scan().to_arrow().num_rows)
' 2>/dev/null | tr -d '[:space:]' || echo "N/A")"
echo "  -> Hot  (ClickHouse fep_logs.tx_log_hot) : ${HOT_CNT} rows"
echo "  -> Cold (Iceberg fep_cold.tx_log_cold)   : ${COLD_CNT} rows"
echo "     (마이크로배치 플러시 주기 30초 내에는 Cold가 일시적으로 적을 수 있습니다.)"

echo ""
echo "Cold 영역 검증 완료."
