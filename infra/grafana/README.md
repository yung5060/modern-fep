# Step 6 — Grafana 통합 거래 로그 조회 화면 & 대시보드 구축 가이드

## 1. 홈서버 공통 `compose.yaml`에 Grafana ClickHouse 플러그인 & Prometheus 타깃 반영

전체 통합본은 [compose.common.yaml](../homeserver/compose.common.yaml)에 정리되어 있습니다.
기존 파일에서 최소 변경만 하려면 아래 3곳만 업데이트하시면 됩니다:

1. **`grafana` 서비스 `environment:`에 ClickHouse 공식 플러그인 추가**
   ```yaml
   GF_INSTALL_PLUGINS: grafana-clickhouse-datasource
   ```
2. **`configs.grafana_datasource`에 ClickHouse 데이터소스 추가**
   ```yaml
        - name: ClickHouse (FEP Hot Logs)
          uid: clickhouse-fep-logs
          type: grafana-clickhouse-datasource
          access: proxy
          editable: true
          jsonData:
            host: clickhouse
            port: 8123
            protocol: http
            defaultDatabase: fep_logs
            username: fep_admin
            tlsSkipVerify: true
          secureJsonData:
            password: fep_admin
   ```
3. **`configs.prometheus_conf`에 `fep-log-bridge` 스크래핑 타깃 추가**
   ```yaml
        - job_name: "fep-log-bridge"
          metrics_path: "/actuator/prometheus"
          scrape_interval: 10s
          static_configs:
            - targets:
                - "host.docker.internal:8091"
   ```

적용 후 컨테이너 반영:
```bash
docker compose up -d prometheus grafana
```

---

## 2. 대시보드 JSON Import (복사-붙여넣기)

Grafana(`http://oksusu-swamp:3000`) → 좌측 **Dashboards** → **New** → **Import** → 아래 두 JSON 파일 내용을 붙여넣기:

1. **통합 거래 로그 조회 & 분석 화면 (ClickHouse Hot)**:
   - 파일: `monitoring/grafana/fep-txlog-search-dashboard.json`
   - 기능:
     - 상단 필터 변수: **기간(Time Picker)**, **인터페이스ID(`interface_id`)**, **응답코드(`response_code`)**, **방향(`direction`)**, **GUID 부분/완전 검색(`guid`)**
     - KPI 카드 6종 (총 로그, 응답 완료, 정상 응답률 `0000`, 거절/오류, 평균/P95 응답시간)
     - 방향별 거래량 추이 & P50/P95/P99 응답시간 추이 & 인터페이스×응답코드 집계
     - **EUC-KR 한글 디코딩 거래 전문 검색 테이블** (`customer_name`, `amount`, `memo`, `raw_payload_text` 원문 포함)
2. **FEP 실시간 운영 모니터링 대시보드 (Prometheus, 보강본)**:
   - 파일: `monitoring/grafana/modern-fep-dashboard.json`
   - 기존 TCP/EAI/JVM 패널 + 신규 **TxLog 발행/폐기/오류율**, **TxLog 유계 버퍼**, **Log-Bridge 초당 Kafka 전달량** 패널 포함

---

## 3. 대시보드 확인용 트래픽 생성

```bash
./test-fixed-homeserver.sh load http://localhost:8090 100
```
Grafana에서 기간을 `Last 1 hour`로 두고 인터페이스(`CARD_AUT`, `BANK_TRF`), 응답코드(`9001`), GUID 필터가 실시간으로 반응하는지 확인하세요!
