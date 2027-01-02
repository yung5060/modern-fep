#!/usr/bin/env bash
# modern-fep 홈서버 EUC-KR 고정길이 표준전문 전용 테스트 스크립트 (curl만 필요, jq 불필요)
#
# 모든 시나리오가 실무 표준 EUC-KR 고정길이 전문 레이아웃(8B 전체길이 + 32B 날짜GUID + 8B IF + 4B 응답코드 + 20B 고객명 + 12B 금액 + 메모)만 사용합니다.
# ActiveMQ -> Divert -> :log-bridge -> Kafka(fep-tx-raw) -> ClickHouse/Iceberg/Grafana 파이프라인 검증에 최적화되어 있습니다.
#
# 사용법:
#   ./scripts/test-fixed-homeserver.sh [scenario] [base_url] [count]
#
# 예시:
#   ./scripts/test-fixed-homeserver.sh                                # 전체 고정길이 시나리오 실행 (http://localhost:8090)
#   ./scripts/test-fixed-homeserver.sh all http://oksusu-swamp:8090   # Tailscale 호스트 대상 전체 실행
#   ./scripts/test-fixed-homeserver.sh outbound                       # 당발 EUC-KR 고정길이 정상 거래
#   ./scripts/test-fixed-homeserver.sh inbound                        # 타발 EUC-KR 고정길이 정상 승인
#   ./scripts/test-fixed-homeserver.sh concurrent                     # 당발 10건 + 타발 10건 동시 실행
#   ./scripts/test-fixed-homeserver.sh load http://localhost:8090 100 # 파이프라인/대시보드 검증용 현실 트래픽 100건 생성

set -euo pipefail

SCENARIO="${1:-all}"
BASE_URL="${2:-${MOCK_BASE_URL:-http://localhost:8090}}"
LOAD_COUNT="${3:-50}"
BASE_URL="${BASE_URL%/}"

PASS_COUNT=0
FAIL_COUNT=0

print_usage() {
  cat <<'EOF'
Usage: ./scripts/test-fixed-homeserver.sh [scenario] [base_url] [count]

Scenarios (100% EUC-KR 고정길이 표준전문 전용):
  all                 전체 10개 고정길이 시나리오 순차 실행 (기본값)
  status              Mock 서버 / VAN / 내부 승인계 연결 상태 확인
  outbound            당발 정상 (BANK_TRF, 홍길동, 50,000원, EUC-KR 바이트 오프셋 검증)
  outbound-delay      당발 400ms 지연 (BAL_INQ, DELAY:400:잔액조회완료)
  outbound-drop       당발 무응답 타임아웃 (CHK_DEBT, DROP_TIMEOUT)
  outbound-disconnect 당발 강제 단절 후 자동 재연결 + 고정길이 전문 복구 확인
  inbound             타발 정상 승인 (CARD_AUT, 김신한, 15,000원, EUC-KR 바이트 오프셋 검증)
  inbound-delay       타발 내부 승인계 400ms 지연 (CARD_AUT, DELAY:400:할부승인완료)
  inbound-decline     타발 내부 승인계 거절 (CARD_AUT, DECLINE -> responseCode=9001 검증)
  inbound-drop        타발 내부 승인계 무응답 타임아웃 (CARD_CNC, DROP_TIMEOUT)
  concurrent          당발 10건 + 타발 10건 고정길이 동시 멀티플렉싱 부하 테스트
  load                로그 파이프라인/Grafana 대시보드 확인용 복합 고정길이 트래픽 생성 (기본 50건)
  large               3.5MB 대용량 EUC-KR 표준전문 당발/타발 왕복 및 Hot/Cold 파이프라인 검증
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
  echo "=== [2] 당발 EUC-KR 고정길이 정상 거래 (BANK_TRF) ==="
  http_post "/api/core/outbound/send-fixed" \
    '{"interfaceId":"BANK_TRF","customerName":"홍길동","amount":50000,"memo":"신한카드 체크출금"}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] \
    && printf '%s' "$HTTP_BODY" | grep -q '"interfaceId":"BANK_TRF"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"0000"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"customerName":"홍길동"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"amountAtByte72":"000000050000"'; then
    pass "outbound" "당발 고정길이 전문 정상 수신 및 바이트 오프셋(72..84) 보존 확인"
  else
    fail "outbound" "당발 고정길이 응답 불일치 (HTTP $HTTP_STATUS)"
  fi
}

run_outbound_delay() {
  echo ""
  echo "=== [3] 당발 EUC-KR 고정길이 지연(400ms) 시뮬레이션 (BAL_INQ) ==="
  http_post "/api/core/outbound/send-fixed" \
    '{"interfaceId":"BAL_INQ","customerName":"이영희","amount":0,"memo":"DELAY:400:잔액조회완료"}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] \
    && printf '%s' "$HTTP_BODY" | grep -q '"interfaceId":"BAL_INQ"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"0000"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"customerName":"이영희"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"memo":"잔액조회완료"'; then
    pass "outbound-delay" "400ms 지연 후 당발 고정길이 정상 응답 수신"
  else
    fail "outbound-delay" "당발 지연 응답 실패 (HTTP $HTTP_STATUS)"
  fi
}

run_outbound_drop() {
  echo ""
  echo "=== [4] 당발 EUC-KR 고정길이 무응답(DROP) 타임아웃 시뮬레이션 (CHK_DEBT) ==="
  http_post "/api/core/outbound/send-fixed" \
    '{"interfaceId":"CHK_DEBT","customerName":"박철수","amount":32000,"memo":"DROP_TIMEOUT","timeoutMs":1500}'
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
  echo "=== [5] 당발 소켓 강제 단절 후 자동 재연결 및 고정길이 전문 복구 확인 ==="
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

  http_post "/api/core/outbound/send-fixed" \
    '{"interfaceId":"BANK_TRF","customerName":"홍길동","amount":10000,"memo":"재연결복구확인"}'
  echo "After reconnect HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] \
    && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"0000"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"memo":"재연결복구확인"'; then
    pass "outbound-disconnect" "강제 단절 후 자동 재연결 및 고정길이 거래 복구 성공"
  else
    fail "outbound-disconnect" "재연결 후 고정길이 거래 실패 (HTTP $HTTP_STATUS)"
  fi
}

run_inbound() {
  echo ""
  echo "=== [6] 타발 EUC-KR 고정길이 정상 승인 (CARD_AUT) ==="
  http_post "/api/van/send-fixed" \
    '{"interfaceId":"CARD_AUT","customerName":"김신한","amount":15000,"memo":"편의점결제"}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] \
    && printf '%s' "$HTTP_BODY" | grep -q '"interfaceId":"CARD_AUT"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"0000"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"customerName":"김신한"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"amountAtByte72":"000000015000"'; then
    pass "inbound" "타발 고정길이 승인 응답 수신 및 바이트 오프셋(72..84) 보존 확인"
  else
    fail "inbound" "타발 고정길이 응답 불일치 (HTTP $HTTP_STATUS)"
  fi
}

run_inbound_delay() {
  echo ""
  echo "=== [7] 타발 EUC-KR 고정길이 지연(400ms) 승인 (CARD_AUT) ==="
  http_post "/api/van/send-fixed" \
    '{"interfaceId":"CARD_AUT","customerName":"최지우","amount":240000,"memo":"DELAY:400:할부승인완료"}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] \
    && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"0000"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"customerName":"최지우"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"memo":"할부승인완료"'; then
    pass "inbound-delay" "400ms 지연 후 타발 고정길이 승인 정상 수신"
  else
    fail "inbound-delay" "타발 지연 응답 실패 (HTTP $HTTP_STATUS)"
  fi
}

run_inbound_decline() {
  echo ""
  echo "=== [8] 타발 EUC-KR 고정길이 거절(9001) 시뮬레이션 (CARD_AUT) ==="
  http_post "/api/van/send-fixed" \
    '{"interfaceId":"CARD_AUT","customerName":"박철수","amount":9900000,"memo":"DECLINE:한도초과"}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "200" ] \
    && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"9001"' \
    && printf '%s' "$HTTP_BODY" | grep -q '"customerName":"박철수"'; then
    pass "inbound-decline" "거절 응답코드(9001) 정상 수신 확인"
  else
    fail "inbound-decline" "거절 응답 불일치 (HTTP $HTTP_STATUS)"
  fi
}

run_inbound_drop() {
  echo ""
  echo "=== [9] 타발 EUC-KR 고정길이 무응답(DROP) 타임아웃 시뮬레이션 (CARD_CNC) ==="
  http_post "/api/van/send-fixed" \
    '{"interfaceId":"CARD_CNC","customerName":"이영희","amount":15000,"memo":"DROP_TIMEOUT","timeoutMs":1500}'
  echo "HTTP $HTTP_STATUS: $HTTP_BODY"
  if [ "$HTTP_STATUS" = "504" ] && printf '%s' "$HTTP_BODY" | grep -q '"error":"TIMEOUT"'; then
    pass "inbound-drop" "VAN 타임아웃(504) 정상 감지"
  else
    fail "inbound-drop" "예상치 못한 응답 (HTTP $HTTP_STATUS)"
  fi
}

run_concurrent() {
  echo ""
  echo "=== [10] 고정길이 동시 멀티플렉싱 테스트 (당발 10건 + 타발 10건 동시 실행) ==="
  local tmp_dir
  tmp_dir="$(mktemp -d)"
  local pids=()

  local names=("홍길동" "김신한" "이영희" "박철수" "최지우")

  for i in $(seq 1 10); do
    local cname="${names[$(( (i - 1) % 5 ))]}"
    local amt=$(( i * 10000 ))
    (
      raw="$(curl -sS -X POST -H "Content-Type: application/json" \
        -d "{\"interfaceId\":\"BANK_TRF\",\"customerName\":\"${cname}\",\"amount\":${amt},\"memo\":\"동시당발_${i}\"}" \
        -w "\n%{http_code}" "${BASE_URL}/api/core/outbound/send-fixed")"
      code="$(printf '%s\n' "$raw" | tail -n 1)"
      body="$(printf '%s\n' "$raw" | sed '$d')"
      if [ "$code" = "200" ] && printf '%s' "$body" | grep -q '"responseCode":"0000"'; then
        echo "PASS" > "${tmp_dir}/out_${i}.result"
      else
        echo "FAIL(${code}:${body})" > "${tmp_dir}/out_${i}.result"
      fi
    ) &
    pids+=($!)
  done

  for i in $(seq 1 10); do
    local cname="${names[$(( (i - 1) % 5 ))]}"
    local amt=$(( i * 5500 ))
    (
      raw="$(curl -sS -X POST -H "Content-Type: application/json" \
        -d "{\"interfaceId\":\"CARD_AUT\",\"customerName\":\"${cname}\",\"amount\":${amt},\"memo\":\"동시타발_${i}\"}" \
        -w "\n%{http_code}" "${BASE_URL}/api/van/send-fixed")"
      code="$(printf '%s\n' "$raw" | tail -n 1)"
      body="$(printf '%s\n' "$raw" | sed '$d')"
      if [ "$code" = "200" ] && printf '%s' "$body" | grep -q '"responseCode":"0000"'; then
        echo "PASS" > "${tmp_dir}/in_${i}.result"
      else
        echo "FAIL(${code}:${body})" > "${tmp_dir}/in_${i}.result"
      fi
    ) &
    pids+=($!)
  done

  for pid in "${pids[@]}"; do
    wait "$pid" || true
  done

  local ok_cnt=0
  local err_cnt=0
  for f in "${tmp_dir}"/*.result; do
    res="$(cat "$f")"
    if [ "$res" = "PASS" ]; then
      ok_cnt=$((ok_cnt + 1))
    else
      err_cnt=$((err_cnt + 1))
      echo "  - $(basename "$f"): $res" >&2
    fi
  done
  rm -rf "$tmp_dir"

  if [ "$ok_cnt" -eq 20 ] && [ "$err_cnt" -eq 0 ]; then
    pass "concurrent" "고정길이 당발 10건 + 타발 10건 (총 20건) 동시 멀티플렉싱 100% 성공"
  else
    fail "concurrent" "성공=${ok_cnt}/20, 실패=${err_cnt}"
  fi
}

run_load() {
  echo ""
  echo "=== [LOAD] 파이프라인/Grafana 검증용 EUC-KR 고정길이 복합 트래픽 ${LOAD_COUNT}건 생성 ==="
  local names=("홍길동" "김신한" "이영희" "박철수" "최지우" "정민수" "강서연")
  local ok_cnt=0
  local err_cnt=0

  for i in $(seq 1 "$LOAD_COUNT"); do
    local cname="${names[$(( (i - 1) % 7 ))]}"
    local amt=$(( (i % 20 + 1) * 4500 ))
    local mod=$(( i % 10 ))

    if [ "$mod" -eq 0 ]; then
      # 10% 타발 거절(9001)
      http_post "/api/van/send-fixed" \
        "{\"interfaceId\":\"CARD_AUT\",\"customerName\":\"${cname}\",\"amount\":${amt},\"memo\":\"DECLINE:한도초과_${i}\"}"
      if [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"9001"'; then
        ok_cnt=$((ok_cnt + 1))
      else
        err_cnt=$((err_cnt + 1))
      fi
    elif [ "$mod" -eq 9 ]; then
      # 10% 당발 지연(150ms)
      http_post "/api/core/outbound/send-fixed" \
        "{\"interfaceId\":\"BAL_INQ\",\"customerName\":\"${cname}\",\"amount\":0,\"memo\":\"DELAY:150:잔액조회_${i}\"}"
      if [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"0000"'; then
        ok_cnt=$((ok_cnt + 1))
      else
        err_cnt=$((err_cnt + 1))
      fi
    elif [ "$mod" -eq 8 ]; then
      # 10% 타발 취소(CARD_CNC)
      http_post "/api/van/send-fixed" \
        "{\"interfaceId\":\"CARD_CNC\",\"customerName\":\"${cname}\",\"amount\":${amt},\"memo\":\"매출취소_${i}\"}"
      if [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"0000"'; then
        ok_cnt=$((ok_cnt + 1))
      else
        err_cnt=$((err_cnt + 1))
      fi
    elif [ $(( i % 2 )) -eq 0 ]; then
      # 당발 계좌이체/체크출금
      local if_id="BANK_TRF"
      if [ $(( i % 4 )) -eq 0 ]; then if_id="CHK_DEBT"; fi
      http_post "/api/core/outbound/send-fixed" \
        "{\"interfaceId\":\"${if_id}\",\"customerName\":\"${cname}\",\"amount\":${amt},\"memo\":\"당발정상거래_${i}\"}"
      if [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"0000"'; then
        ok_cnt=$((ok_cnt + 1))
      else
        err_cnt=$((err_cnt + 1))
      fi
    else
      # 타발 카드승인
      http_post "/api/van/send-fixed" \
        "{\"interfaceId\":\"CARD_AUT\",\"customerName\":\"${cname}\",\"amount\":${amt},\"memo\":\"가맹점승인_${i}\"}"
      if [ "$HTTP_STATUS" = "200" ] && printf '%s' "$HTTP_BODY" | grep -q '"responseCode":"0000"'; then
        ok_cnt=$((ok_cnt + 1))
      else
        err_cnt=$((err_cnt + 1))
      fi
    fi
  done

  echo "생성 완료: 성공=${ok_cnt}/${LOAD_COUNT}, 실패=${err_cnt}"
  if [ "$err_cnt" -eq 0 ]; then
    pass "load" "고정길이 복합 트래픽 ${LOAD_COUNT}건(REQ/RES 총 $((LOAD_COUNT * 2))건 로그) 생성 성공"
  else
    fail "load" "성공=${ok_cnt}/${LOAD_COUNT}, 실패=${err_cnt}"
  fi
}

send_large_fixed() {
  local label="$1"
  local path="$2"
  local iface="$3"
  local cname="$4"
  local amount="$5"

  local payload_file resp_file http_code
  payload_file="$(mktemp)"
  resp_file="$(mktemp)"

  # 1블록(EUC-KR 34B: 한글 8자*2B + ASCII 18B) x 108,000회 ≈ 3.50 MiB EUC-KR 표준전문
  awk -v iface="$iface" -v cname="$cname" -v amt="$amount" 'BEGIN {
    printf "{\"interfaceId\":\"%s\",\"customerName\":\"%s\",\"amount\":%s,\"timeoutMs\":20000,\"memo\":\"", iface, cname, amt;
    chunk = "대용량정산내역행_0123456789ABCDEF|";
    for (i = 0; i < 108000; i++) { printf "%s", chunk; }
    printf "\"}";
  }' > "$payload_file"

  http_code="$(curl -sS --max-time 30 -X POST -H "Content-Type: application/json" \
    --data-binary "@${payload_file}" -o "${resp_file}" -w "%{http_code}" "${BASE_URL}${path}" || echo "000")"

  local head_tail summary req_bytes res_bytes
  head_tail="$(head -c 1024 "${resp_file}" 2>/dev/null || true) $(tail -c 256 "${resp_file}" 2>/dev/null || true)"
  summary="$(printf '%s' "${head_tail}" | grep -oE '"(txId|requestBytes|responseBytes|responseCode|telegramLength|elapsedMs)":[^,}]+' | tr '\n' ' ' || true)"
  req_bytes="$(printf '%s' "${head_tail}" | grep -oE '"requestBytes":[0-9]+' | head -n 1 | cut -d: -f2 || true)"
  res_bytes="$(printf '%s' "${head_tail}" | grep -oE '"responseBytes":[0-9]+' | head -n 1 | cut -d: -f2 || true)"
  if [ -n "$summary" ]; then
    echo "HTTP ${http_code}: ${summary}"
  else
    echo "HTTP ${http_code}: $(head -c 500 "${resp_file}" 2>/dev/null || true)"
  fi

  if [ "$http_code" = "200" ] \
    && printf '%s' "${head_tail}" | grep -q '"responseCode":"0000"' \
    && [ -n "$req_bytes" ] && [ "$req_bytes" -ge 3500000 ] \
    && [ "$req_bytes" = "$res_bytes" ]; then
    pass "$label" "3.5MB 대용량 EUC-KR 표준전문 왕복 성공 (${req_bytes}B, 8B 길이헤더 일치)"
  else
    fail "$label" "3.5MB 대용량 전문 실패 (HTTP ${http_code}, req=${req_bytes:-0}B, res=${res_bytes:-0}B)"
  fi

  rm -f "$payload_file" "$resp_file"
}

run_large() {
  echo ""
  echo "=== [11] 3.5MB 대용량 EUC-KR 표준전문 당발/타발 왕복 테스트 ==="
  send_large_fixed "large-outbound" "/api/core/outbound/send-fixed" "BATCH_TX" "홍길동" "50000000"
  send_large_fixed "large-inbound"  "/api/van/send-fixed"          "BATCH_IN" "최지우" "75000000"
}

echo "=========================================="
echo " modern-fep Fixed-Length EUC-KR Test Suite"
echo " Target: ${BASE_URL} | Scenario: ${SCENARIO}"
echo "=========================================="

case "$SCENARIO" in
  all)
    run_status
    run_outbound
    run_outbound_delay
    run_outbound_drop
    run_outbound_disconnect
    run_inbound
    run_inbound_delay
    run_inbound_decline
    run_inbound_drop
    run_concurrent
    ;;
  status)              run_status ;;
  outbound)            run_outbound ;;
  outbound-delay)      run_outbound_delay ;;
  outbound-drop)       run_outbound_drop ;;
  outbound-disconnect) run_outbound_disconnect ;;
  inbound)             run_inbound ;;
  inbound-delay)       run_inbound_delay ;;
  inbound-decline)     run_inbound_decline ;;
  inbound-drop)        run_inbound_drop ;;
  concurrent)          run_concurrent ;;
  load)                run_load ;;
  large)               run_large ;;
  *)
    echo "Unknown scenario: $SCENARIO" >&2
    print_usage >&2
    exit 2
    ;;
esac

echo ""
echo "=========================================="
echo " Summary: PASS=${PASS_COUNT}, FAIL=${FAIL_COUNT}"
echo "=========================================="

if [ "$FAIL_COUNT" -gt 0 ]; then
  exit 1
fi
