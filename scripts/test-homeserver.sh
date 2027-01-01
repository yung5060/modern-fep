#!/usr/bin/env bash
# modern-fep 홈서버 실동작 E2E 시나리오 테스트 스크립트 (curl만 필요, jq 불필요)
#
# 사용법:
#   ./scripts/test-homeserver.sh [scenario] [base_url]
#
# 예시:
#   ./scripts/test-homeserver.sh                                # 전체 시나리오 실행 (http://localhost:8090)
#   ./scripts/test-homeserver.sh all http://oksusu-swamp:8090   # Tailscale 호스트 대상 전체 실행
#   ./scripts/test-homeserver.sh outbound                       # 당발 정상 거래만 실행
#   ./scripts/test-homeserver.sh inbound                        # 타발 정상 승인만 실행
#   ./scripts/test-homeserver.sh concurrent                     # 당발 10건 + 타발 10건 동시 실행

set -euo pipefail

SCENARIO="${1:-all}"
BASE_URL="${2:-${MOCK_BASE_URL:-http://localhost:8090}}"
BASE_URL="${BASE_URL%/}"

PASS_COUNT=0
FAIL_COUNT=0

print_usage() {
  cat <<'EOF'
Usage: ./scripts/test-homeserver.sh [scenario] [base_url]

Scenarios:
  all                 전체 시나리오 순차 실행 (기본값)
  status              Mock 서버 / VAN / 내부 승인계 연결 상태 및 통계 조회
  outbound            당발 정상 거래 (Mock 승인계 -> Artemis -> FEP -> Mock 대외기관)
  outbound-fixed      당발 EUC-KR 고정길이 전문 (한글 2B 바이트 오프셋 보존 검증)
  outbound-delay      당발 500ms 지연 시뮬레이션
  outbound-drop       당발 무응답 타임아웃 시뮬레이션 (STATELESS/STATEFUL 모두 호환)
  outbound-disconnect 당발 소켓 강제 단절 후 자동 재연결 및 거래 복구 확인
  inbound             타발 정상 승인 (Mock VAN -> FEP -> Artemis -> Mock 내부 승인계)
  inbound-fixed       타발 EUC-KR 고정길이 승인 전문 (한글 2B 바이트 오프셋 보존 검증)
  inbound-delay       타발 내부 승인계 500ms 지연 시뮬레이션
  inbound-decline     타발 내부 승인계 거절(DECLINE) 시뮬레이션
  inbound-drop        타발 내부 승인계 무응답 타임아웃 시뮬레이션
  concurrent          당발 10건 + 타발 10건 동시 멀티플렉싱 부하 테스트
EOF
}

if [ "$SCENARIO" = "-h" ] || [ "$SCENARIO" = "--help" ]; then
  print_usage
  exit 0
fi

HTTP_STATUS=""
HTTP_BODY=""

http_get() {
  local path="$1"
  local raw
  raw="$(curl -sS -w "\n%{http_code}" "${BASE_URL}${path}")"
  HTTP_STATUS="$(printf '%s\n' "$raw" | tail -n 1)"
  HTTP_BODY="$(printf '%s\n' "$raw" | sed '$d')"
}

http_post() {
  local path="$1"
  local payload="${2:-}"
  local raw
  if [ -n "$payload" ]; then
    raw="$(curl -sS -X POST -H "Content-Type: application/json" -d "$payload" -w "\n%{http_code}" "${BASE_URL}${path}")"
  else
    raw="$(curl -sS -X POST -w "\n%{http_code}" "${BASE_URL}${path}")"
  fi
  HTTP_STATUS="$(printf '%s\n' "$raw" | tail -n 1)"
  HTTP_BODY="$(printf '%s\n' "$raw" | sed '$d')"
}

pass() {
  local name="$1"
  local detail="$2"
  PASS_COUNT=$((PASS_COUNT + 1))
  echo "[PASS] $name - $detail"
}

fail() {
  local name="$1"
  local detail="$2"
  FAIL_COUNT=$((FAIL_COUNT + 1))
  echo "[FAIL] $name - $detail" >&2
}

run_status() {
  echo ""
  echo "=== [1] 상태 확인 (GET /api/status) ==="
  http_get "/api/status"
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] \
    && printf '%s' "$HTTP_BODY" | grep -q '"running":true' \
    && printf '%s' "$HTTP_BODY" | grep -q '"connected":true' \
    && printf '%s' "$HTTP_BODY" | grep -q '"enabled":true'; then
    pass "status" "Mock 대외기관 서버 / VAN 클라이언트 / 내부 승인계 정상 기동 확인"
  else
    fail "status" "기대 상태 미충족 (HTTP $HTTP_STATUS)"
  fi
}

run_outbound() {
  echo ""
  echo "=== [2] 당발 정상 거래 (POST /api/core/outbound/send) ==="
  http_post "/api/core/outbound/send" '{"body":"TRANSFER:50000"}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -q 'RES:TRANSFER:50000'; then
    pass "outbound" "당발 왕복 응답 정상 수신"
  else
    fail "outbound" "응답 불일치 (HTTP $HTTP_STATUS)"
  fi
}

run_outbound_fixed() {
  echo ""
  echo "=== [2-1] 당발 EUC-KR 고정길이 전문 (POST /api/core/outbound/send-fixed) ==="
  http_post "/api/core/outbound/send-fixed" '{"interfaceId":"BANK_TRF","customerName":"홍길동","amount":50000,"memo":"신한카드 체크출금"}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] \
    && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"0000"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"amountAtByte44":"000000050000"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"customerName":"홍길동"'; then
    pass "outbound-fixed" "당발 EUC-KR 고정길이 바이트 오프셋(44..56) 보존 확인"
  else
    fail "outbound-fixed" "당발 고정길이 응답 불일치 (HTTP $HTTP_STATUS)"
  fi
}

run_outbound_delay() {
  echo ""
  echo "=== [3] 당발 지연(500ms) 시뮬레이션 ==="
  http_post "/api/core/outbound/send" '{"body":"DELAY:500:AUTH"}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -q 'RES:AUTH'; then
    pass "outbound-delay" "500ms 지연 후 정상 응답 수신"
  else
    fail "outbound-delay" "지연 응답 실패 (HTTP $HTTP_STATUS)"
  fi
}

run_outbound_drop() {
  echo ""
  echo "=== [4] 당발 무응답(DROP) 타임아웃 시뮬레이션 ==="
  http_post "/api/core/outbound/send" '{"body":"DROP_TEST","timeoutMs":1500}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "504" ] && printf '%s' "$HTTP_BODY" | grep -q '"error":"TIMEOUT"'; then
    pass "outbound-drop" "STATELESS 모드 앞단 타임아웃(504) 정상 감지"
  elif [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -q '"fepErrorCode":"TIMEOUT"'; then
    pass "outbound-drop" "STATEFUL 모드 FEP Fail-Fast TIMEOUT 회신 확인"
  else
    fail "outbound-drop" "예상치 못한 응답 (HTTP $HTTP_STATUS)"
  fi
}

run_outbound_disconnect() {
  echo ""
  echo "=== [5] 당발 소켓 강제 단절 및 자동 재연결 복구 검증 ==="
  http_post "/api/server/disconnect-all"
  echo "Disconnect HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" != "200" ]; then
    fail "outbound-disconnect" "강제 단절 API 호출 실패 (HTTP $HTTP_STATUS)"
    return
  fi

  local reconnected="false"
  for _ in $(seq 1 25); do
    sleep 0.2
    http_get "/api/status"
    if [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -Eq '"activeConnections":[1-9]'; then
      reconnected="true"
      break
    fi
  done

  if [ "$reconnected" != "true" ]; then
    fail "outbound-disconnect" "5초 내 자동 재연결 실패"
    return
  fi

  http_post "/api/core/outbound/send" '{"body":"AFTER_RECONNECT"}'
  echo "After reconnect HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -q 'RES:AFTER_RECONNECT'; then
    pass "outbound-disconnect" "강제 단절 후 자동 재연결 및 거래 복구 성공"
  else
    fail "outbound-disconnect" "재연결 후 거래 실패 (HTTP $HTTP_STATUS)"
  fi
}

run_inbound() {
  echo ""
  echo "=== [6] 타발 정상 승인 거래 (POST /api/van/send) ==="
  http_post "/api/van/send" '{"body":"AUTH:10000"}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -q 'APPROVED:AUTH:10000'; then
    pass "inbound" "타발 승인 왕복 응답 정상 수신"
  else
    fail "inbound" "타발 응답 불일치 (HTTP $HTTP_STATUS)"
  fi
}

run_inbound_fixed() {
  echo ""
  echo "=== [6-1] 타발 EUC-KR 고정길이 승인 전문 (POST /api/van/send-fixed) ==="
  http_post "/api/van/send-fixed" '{"interfaceId":"CARD_AUT","customerName":"김신한","amount":15000,"memo":"편의점결제"}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] \
    && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"0000"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"amountAtByte44":"000000015000"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"customerName":"김신한"'; then
    pass "inbound-fixed" "타발 EUC-KR 고정길이 바이트 오프셋(44..56) 보존 확인"
  else
    fail "inbound-fixed" "타발 고정길이 응답 불일치 (HTTP $HTTP_STATUS)"
  fi
}

run_inbound_delay() {
  echo ""
  echo "=== [7] 타발 내부 승인계 지연(500ms) 시뮬레이션 ==="
  http_post "/api/van/send" '{"body":"DELAY:500:AUTH:20000"}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -q 'APPROVED:AUTH:20000'; then
    pass "inbound-delay" "500ms 지연 후 타발 승인 정상 수신"
  else
    fail "inbound-delay" "타발 지연 응답 실패 (HTTP $HTTP_STATUS)"
  fi
}

run_inbound_decline() {
  echo ""
  echo "=== [8] 타발 내부 승인계 거절(DECLINE) 시뮬레이션 ==="
  http_post "/api/van/send" '{"body":"DECLINE:LIMIT"}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -q 'DECLINED:DECLINE:LIMIT'; then
    pass "inbound-decline" "거절 응답 정상 수신"
  else
    fail "inbound-decline" "거절 응답 실패 (HTTP $HTTP_STATUS)"
  fi
}

run_inbound_drop() {
  echo ""
  echo "=== [9] 타발 내부 승인계 무응답(DROP) 타임아웃 시뮬레이션 ==="
  http_post "/api/van/send" '{"body":"DROP_TEST","timeoutMs":1500}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "504" ] && printf '%s' "$HTTP_BODY" | grep -q '"error":"TIMEOUT"'; then
    pass "inbound-drop" "VAN 타임아웃(504) 정상 감지"
  else
    fail "inbound-drop" "예상치 못한 응답 (HTTP $HTTP_STATUS)"
  fi
}

run_concurrent() {
  echo ""
  echo "=== [10] 동시 멀티플렉싱 테스트 (당발 10건 + 타발 10건 동시 실행) ==="
  local tmp_dir
  tmp_dir="$(mktemp -d)"

  local pids=()
  for i in $(seq 1 10); do
    (
      raw="$(curl -sS -X POST -H "Content-Type: application/json" \
        -d "{\"body\":\"CONC_OUT_${i}\"}" \
        -w "\n%{http_code}" "${BASE_URL}/api/core/outbound/send")"
      code="$(printf '%s\n' "$raw" | tail -n 1)"
      body="$(printf '%s\n' "$raw" | sed '$d')"
      if [ "$code" = "200" ] && printf '%s' "$body" | grep -q "RES:CONC_OUT_${i}"; then
        echo "OK" > "${tmp_dir}/out_${i}.result"
      else
        echo "FAIL($code:$body)" > "${tmp_dir}/out_${i}.result"
      fi
    ) &
    pids+=($!)

    (
      raw="$(curl -sS -X POST -H "Content-Type: application/json" \
        -d "{\"body\":\"CONC_IN_${i}\"}" \
        -w "\n%{http_code}" "${BASE_URL}/api/van/send")"
      code="$(printf '%s\n' "$raw" | tail -n 1)"
      body="$(printf '%s\n' "$raw" | sed '$d')"
      if [ "$code" = "200" ] && printf '%s' "$body" | grep -q "APPROVED:CONC_IN_${i}"; then
        echo "OK" > "${tmp_dir}/in_${i}.result"
      else
        echo "FAIL($code:$body)" > "${tmp_dir}/in_${i}.result"
      fi
    ) &
    pids+=($!)
  done

  for pid in "${pids[@]}"; do
    wait "$pid" || true
  done

  local ok_count=0
  local bad_count=0
  for f in "${tmp_dir}"/*.result; do
    if [ "$(cat "$f")" = "OK" ]; then
      ok_count=$((ok_count + 1))
    else
      bad_count=$((bad_count + 1))
      echo "  - $(basename "$f"): $(cat "$f")" >&2
    fi
  done

  rm -rf "$tmp_dir"

  if [ "$ok_count" -eq 20 ] && [ "$bad_count" -eq 0 ]; then
    pass "concurrent" "당발 10건 + 타발 10건 (총 20건) 동시 처리 100% 성공"
  else
    fail "concurrent" "성공=${ok_count}/20, 실패=${bad_count}"
  fi
}

echo "========================================"
echo " modern-fep Homeserver Scenario Test"
echo " Target: $BASE_URL (scenario=$SCENARIO)"
echo "========================================"

case "$SCENARIO" in
  all)
    run_status
    run_outbound
    run_outbound_fixed
    run_outbound_delay
    run_outbound_drop
    run_outbound_disconnect
    run_inbound
    run_inbound_fixed
    run_inbound_delay
    run_inbound_decline
    run_inbound_drop
    run_concurrent
    ;;
  status)              run_status ;;
  outbound)            run_outbound ;;
  outbound-fixed)      run_outbound_fixed ;;
  outbound-delay)      run_outbound_delay ;;
  outbound-drop)       run_outbound_drop ;;
  outbound-disconnect) run_outbound_disconnect ;;
  inbound)             run_inbound ;;
  inbound-fixed)       run_inbound_fixed ;;
  inbound-delay)       run_inbound_delay ;;
  inbound-decline)     run_inbound_decline ;;
  inbound-drop)        run_inbound_drop ;;
  concurrent)          run_concurrent ;;
  *)
    echo "Unknown scenario: $SCENARIO" >&2
    print_usage >&2
    exit 2
    ;;
esac

echo ""
echo "========================================"
echo " Summary: PASS=$PASS_COUNT, FAIL=$FAIL_COUNT"
echo "========================================"

if [ "$FAIL_COUNT" -gt 0 ]; then
  exit 1
fi
exit 0
