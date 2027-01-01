#!/usr/bin/env bash
# modern-fep 홈서버 상시 당/타발 EUC-KR 고정길이 표준전문 트래픽 생성기 (curl만 필요, jq 불필요)
#
# 특징:
#   - 100% EUC-KR 고정길이 표준전문(/api/core/outbound/send-fixed, /api/van/send-fixed)만 사용
#   - 정상(0000) · 지연(150~600ms) · 거절(9001) · 간헐적 무응답(DROP -> NO_RES)을 현실 비율로 혼합 발행
#   - Ctrl+C / SIGTERM 시 누적 통계 출력 후 안전 종료 (nohup / tmux 백그라운드 실행 지원)
#
# 사용법:
#   ./scripts/traffic-generator-homeserver.sh [base_url] [interval_sec] [max_count]
#
# 예시:
#   ./scripts/traffic-generator-homeserver.sh                                # 1초 간격 무한 실행 (http://localhost:8090)
#   ./scripts/traffic-generator-homeserver.sh http://localhost:8090 0.5      # 0.5초(2 TPS) 간격 무한 실행
#   ./scripts/traffic-generator-homeserver.sh http://localhost:8090 1 300    # 1초 간격 300건 후 자동 종료
#   nohup bash traffic-generator-homeserver.sh http://localhost:8090 2 > traffic.log 2>&1 &

set -euo pipefail

if [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
  sed -n '2,18p' "$0"
  exit 0
fi

BASE_URL="${1:-${MOCK_BASE_URL:-http://localhost:8090}}"
INTERVAL_SEC="${2:-1}"
MAX_COUNT="${3:-0}"
BASE_URL="${BASE_URL%/}"

NAMES=("홍길동" "김신한" "이영희" "박철수" "최지우" "정민수" "강서연" "윤도현" "한소희" "오지훈")
MERCHANTS=("스타벅스강남" "GS25역삼" "쿠팡로켓결제" "배달의민족" "이마트성수" "올리브영명동" "카카오택시" "교보문고광화문")
DECLINE_REASONS=("한도초과" "잔액부족" "비밀번호오류" "거래정지카드")

SENT=0
OK_CNT=0
DECLINE_CNT=0
TIMEOUT_CNT=0
ERR_CNT=0
RUNNING=1

print_summary() {
  echo ""
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] Stopped. total_sent=${SENT}, ok=${OK_CNT}, decline(9001)=${DECLINE_CNT}, timeout(DROP)=${TIMEOUT_CNT}, err=${ERR_CNT}"
}

on_signal() {
  RUNNING=0
}

trap on_signal INT TERM

post_fixed() {
  local path="$1"
  local payload="$2"
  local raw code body
  raw="$(curl -sS --max-time 12 -X POST -H "Content-Type: application/json" -d "$payload" -w "\n%{http_code}" "${BASE_URL}${path}" 2>/dev/null || printf '\n000')"
  code="$(printf '%s\n' "$raw" | tail -n 1)"
  body="$(printf '%s\n' "$raw" | sed '$d')"
  printf '%s\n%s' "$code" "$body"
}

echo "============================================================"
echo " modern-fep Continuous Fixed-Length Traffic Generator"
echo " Target   : ${BASE_URL}"
echo " Interval : ${INTERVAL_SEC}s | MaxCount: ${MAX_COUNT} (0=unlimited)"
echo " Started  : $(date '+%Y-%m-%d %H:%M:%S')"
echo "============================================================"

while [ "$RUNNING" -eq 1 ]; do
  SENT=$((SENT + 1))

  name_idx=$(( RANDOM % ${#NAMES[@]} ))
  merch_idx=$(( RANDOM % ${#MERCHANTS[@]} ))
  decline_idx=$(( RANDOM % ${#DECLINE_REASONS[@]} ))

  cname="${NAMES[$name_idx]}"
  merchant="${MERCHANTS[$merch_idx]}"
  decline_reason="${DECLINE_REASONS[$decline_idx]}"
  amount=$(( (RANDOM % 95 + 5) * 1000 ))
  roll=$(( RANDOM % 100 ))

  if [ "$roll" -lt 45 ]; then
    # 45%: 타발 카드 승인 정상 (CARD_AUT -> 0000)
    res="$(post_fixed "/api/van/send-fixed" "{\"interfaceId\":\"CARD_AUT\",\"customerName\":\"${cname}\",\"amount\":${amount},\"memo\":\"${merchant}_${SENT}\"}")"
    code="$(printf '%s\n' "$res" | head -n 1)"
    body="$(printf '%s\n' "$res" | tail -n +2)"
    if [ "$code" = "200" ] && printf '%s' "$body" | grep -q '"responseCode":"0000"'; then
      OK_CNT=$((OK_CNT + 1))
    else
      ERR_CNT=$((ERR_CNT + 1))
    fi

  elif [ "$roll" -lt 70 ]; then
    # 25%: 당발 계좌이체/체크출금 정상 (BANK_TRF / CHK_DEBT -> 0000)
    if_id="BANK_TRF"
    memo_prefix="계좌이체"
    if [ $(( roll % 2 )) -eq 0 ]; then
      if_id="CHK_DEBT"
      memo_prefix="체크출금"
    fi
    res="$(post_fixed "/api/core/outbound/send-fixed" "{\"interfaceId\":\"${if_id}\",\"customerName\":\"${cname}\",\"amount\":${amount},\"memo\":\"${memo_prefix}_${SENT}\"}")"
    code="$(printf '%s\n' "$res" | head -n 1)"
    body="$(printf '%s\n' "$res" | tail -n +2)"
    if [ "$code" = "200" ] && printf '%s' "$body" | grep -q '"responseCode":"0000"'; then
      OK_CNT=$((OK_CNT + 1))
    else
      ERR_CNT=$((ERR_CNT + 1))
    fi

  elif [ "$roll" -lt 80 ]; then
    # 10%: 타발 매출취소 정상 (CARD_CNC -> 0000)
    res="$(post_fixed "/api/van/send-fixed" "{\"interfaceId\":\"CARD_CNC\",\"customerName\":\"${cname}\",\"amount\":${amount},\"memo\":\"매출취소_${merchant}\"}")"
    code="$(printf '%s\n' "$res" | head -n 1)"
    body="$(printf '%s\n' "$res" | tail -n +2)"
    if [ "$code" = "200" ] && printf '%s' "$body" | grep -q '"responseCode":"0000"'; then
      OK_CNT=$((OK_CNT + 1))
    else
      ERR_CNT=$((ERR_CNT + 1))
    fi

  elif [ "$roll" -lt 90 ]; then
    # 10%: 당/타발 지연 시뮬레이션 (150~600ms -> P95/P99 차트 변동 생성)
    delay_ms=$(( (RANDOM % 451) + 150 ))
    if [ $(( roll % 2 )) -eq 0 ]; then
      res="$(post_fixed "/api/core/outbound/send-fixed" "{\"interfaceId\":\"BAL_INQ\",\"customerName\":\"${cname}\",\"amount\":0,\"memo\":\"DELAY:${delay_ms}:잔액조회지연\"}")"
    else
      res="$(post_fixed "/api/van/send-fixed" "{\"interfaceId\":\"CARD_AUT\",\"customerName\":\"${cname}\",\"amount\":${amount},\"memo\":\"DELAY:${delay_ms}:할부승인지연\"}")"
    fi
    code="$(printf '%s\n' "$res" | head -n 1)"
    body="$(printf '%s\n' "$res" | tail -n +2)"
    if [ "$code" = "200" ] && printf '%s' "$body" | grep -q '"responseCode":"0000"'; then
      OK_CNT=$((OK_CNT + 1))
    else
      ERR_CNT=$((ERR_CNT + 1))
    fi

  elif [ "$roll" -lt 98 ]; then
    # 8%: 타발 거절 (CARD_AUT -> 9001)
    res="$(post_fixed "/api/van/send-fixed" "{\"interfaceId\":\"CARD_AUT\",\"customerName\":\"${cname}\",\"amount\":${amount},\"memo\":\"DECLINE:${decline_reason}\"}")"
    code="$(printf '%s\n' "$res" | head -n 1)"
    body="$(printf '%s\n' "$res" | tail -n +2)"
    if [ "$code" = "200" ] && printf '%s' "$body" | grep -q '"responseCode":"9001"'; then
      DECLINE_CNT=$((DECLINE_CNT + 1))
    else
      ERR_CNT=$((ERR_CNT + 1))
    fi

  else
    # 2%: 무응답 드롭 (DROP -> NO_RES 배지 확인용)
    if [ $(( roll % 2 )) -eq 0 ]; then
      res="$(post_fixed "/api/core/outbound/send-fixed" "{\"interfaceId\":\"CHK_DEBT\",\"customerName\":\"${cname}\",\"amount\":${amount},\"memo\":\"DROP_SIM_${SENT}\",\"timeoutMs\":1200}")"
    else
      res="$(post_fixed "/api/van/send-fixed" "{\"interfaceId\":\"CARD_CNC\",\"customerName\":\"${cname}\",\"amount\":${amount},\"memo\":\"DROP_SIM_${SENT}\",\"timeoutMs\":1200}")"
    fi
    code="$(printf '%s\n' "$res" | head -n 1)"
    body="$(printf '%s\n' "$res" | tail -n +2)"
    if [ "$code" = "504" ] || printf '%s' "$body" | grep -q '"fepErrorCode":"TIMEOUT"'; then
      TIMEOUT_CNT=$((TIMEOUT_CNT + 1))
    else
      ERR_CNT=$((ERR_CNT + 1))
    fi
  fi

  if [ $(( SENT % 20 )) -eq 0 ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] sent=${SENT} ok=${OK_CNT} decline=${DECLINE_CNT} timeout=${TIMEOUT_CNT} err=${ERR_CNT}"
  fi

  if [ "$MAX_COUNT" -gt 0 ] && [ "$SENT" -ge "$MAX_COUNT" ]; then
    break
  fi

  if [ "$RUNNING" -eq 1 ]; then
    sleep "$INTERVAL_SEC"
  fi
done

print_summary
