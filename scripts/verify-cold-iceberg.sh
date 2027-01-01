#!/usr/bin/env bash
# Step 5 — Cold 영역 (SeaweedFS S3 + Apache Iceberg + DuckDB 온디맨드 조회) 검증 스크립트
#
# 사용법:
#   ./scripts/verify-cold-iceberg.sh [extra query_cold.py args...]
# 예시:
#   ./scripts/verify-cold-iceberg.sh
#   ./scripts/verify-cold-iceberg.sh --interface-id CARD_AUT --response-code 9001

set -euo pipefail

echo "=================================================="
echo " Cold Tier Verification (SeaweedFS + Iceberg + DuckDB)"
echo "=================================================="

echo ""
echo "[1] SeaweedFS Iceberg REST Catalog 응답 확인 (http://localhost:8181/v1/config):"
curl -fsS "http://localhost:8181/v1/config" || echo "(warn: /v1/config 직접 확인 실패 — 컨테이너 내부 로그 확인)"
echo ""

echo ""
echo "[2] fep-cold-loader 최근 커밋 로그:"
docker logs --tail 15 fep-cold-loader

echo ""
echo "[3] DuckDB 온디맨드 Iceberg(ZSTD Parquet) 조회:"
docker exec fep-cold-loader python /app/query_cold.py "$@"

echo ""
echo "Cold 영역 검증 완료."
