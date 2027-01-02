# modern-fep

**Spring Boot 4.2 + Kotlin Coroutines + WebFlux(Netty 4.2) + JMS(ActiveMQ Artemis / TIBCO EMS 호환)** 기반으로 구현한 현대적 금융권 **FEP(Front-End Processor)** 및 **비침투적 통합 거래 로그 파이프라인(Hot & Cold Lakehouse)** 프로젝트입니다.

레거시 금융권 대외계(eLink + TIBCO EMS 등)에서 사용되는 **TCP/IP 소켓 연결 유지형(Persistent / Keep-Alive) 통신**, **EAI(JMS) 당발·타발 연동**, **EUC-KR 고정길이 표준전문(대용량 3~4MB+ 포함)** 처리부터, 코어 거래 성능에 영향을 주지 않고 원문 바이트를 수집·압축·조회하는 **ClickHouse(Hot) + Apache Iceberg/Parquet(Cold) + Schema-on-Read** 아키텍처까지 한 번에 검증할 수 있도록 구성했습니다.

---

## 전체 아키텍처

### 1. 코어 FEP 당발·타발 거래 처리

```text
[당발 (Outbound): 내부 시스템 → 대외기관]
내부 시스템/계정계 ──▶ EAI (FEP.OUTBOUND.REQ.Q) ──▶ modern-fep (TCP Client) ──▶ 대외기관 (:9000)
내부 시스템/계정계 ◀── EAI (FEP.OUTBOUND.RES.Q) ◀── modern-fep (TCP Client) ◀── 대외기관 (:9000)

[타발 (Inbound): 대외기관/VAN → 내부 시스템]
대외기관/VAN ──▶ modern-fep (TCP Server :9100) ──▶ EAI (FEP.INBOUND.REQ.Q) ──▶ 내부 승인계/계정계
대외기관/VAN ◀── modern-fep (TCP Server :9100) ◀── EAI (FEP.INBOUND.RES.Q) ◀── 내부 승인계/계정계
```

당발·타발 모두 설정(`mode`) 한 줄로 두 가지 동작 방식을 선택할 수 있습니다.

| 모드 | 특징 | 적합한 환경 |
| --- | --- | --- |
| **`STATELESS`** *(기본값)* | GUID 인메모리 바인딩 없이 **송신/수신 전용 스레드 풀을 완전 분리**해 패스스루 처리 (타발은 `FEP_SOURCE_CHANNEL_ID` 헤더로 원 VAN 소켓 라우팅) | 레거시 eLink 패턴 1, 고TPS 승인/다중 회선, 앞단 계정계가 타임아웃을 관리하는 구조 |
| **`STATEFUL`** | `PendingRequestRegistry` + `CompletableDeferred`로 FEP가 직접 응답 매칭·타임아웃·단절 Fail-Fast 제어 (타발은 내부 지연 시 VAN에 자동 타임아웃 거절 전문 회신 가능) | FEP가 대외기관 지연/단절을 즉시 감지하고 제어해야 하는 구조 |

### 2. 비침투적 통합 거래 로그 파이프라인 (Hot & Cold + Schema-on-Read)

레거시 EAI(TIBCO EMS / ActiveMQ) 로그 적재 경로를 건드리지 않고 **Non-Exclusive Divert**로 원문을 복제해, 실시간 조회(Hot)와 장기 저비용 보관(Cold)을 분리한 구조입니다.

```text
modern-fep (Async Drop-On-Full 버퍼, 코어 거래 무영향)
   │  EUC-KR 순수 원문 바이트 + 경량 헤더
   ▼
ActiveMQ Artemis
   ├─▶ FEP.TX.LOG.ORIG.Q   (기존 레거시 로거 경로 유지)
   └─▶ [Non-Exclusive Divert] ─▶ FEP.TX.LOG.MIRROR.Q (장애 시 DROP 격리)
                                         │
                                         ▼
                              :log-bridge (:8091)
                              (ZSTD 압축 발행 + 원문 스트리밍 다운로드 API)
                                         │
                                         ▼
                              Kafka [fep-tx-raw] (토픽별 10MB 분리 + ZSTD)
                                   ┌─────┴─────┐
                                   ▼           ▼
                    [Hot 영역: 최근 7일]    [Cold 영역: 장기 보관]
                    ClickHouse (Kafka MV    fep-cold-loader (Python 마이크로배치)
                    → MergeTree ZSTD(3))           │
                                   │               ▼
                    v_tx_log_decoded        SeaweedFS (S3 :8333 + Iceberg REST :8181)
                    (EUC-KR 바이트 슬라이싱)       │  Parquet(ZSTD), 일별 파티션
                                   │               ▼
                    Grafana (:3000)         fep-cold-ui (:8092)
                    Master-Detail 조회      독립 웹 검색 UI (FastAPI + PyIceberg
                    + 원클릭 원문 다운로드    + DuckDB 200MB 격리 + 원문 다운로드)
```

---

## 실무 표준 52B EUC-KR 고정길이 전문 및 대용량(3~4MB+) 수용

### 표준 전문 레이아웃 (바이트 오프셋 기준)

실제 금융권 대외계/내부 백엔드 표준을 반영해 **8바이트 전체 길이 헤더(헤더 포함) + 32바이트 날짜·시분초(ms) 기반 GUID**로 구성된 52B 공통 헤더를 사용합니다. 원문은 **순수 EUC-KR 바이트 원형** 그대로 저장하고, 조회 시점에만 바이트 오프셋으로 슬라이싱(**Schema-on-Read**)합니다.

| 바이트 구간 (0-indexed) | 길이 | 필드명 | 인코딩 / 형식 | 비고 |
| --- | --- | --- | --- | --- |
| `[0..8)` | 8B | `TOTAL_LENGTH` | ASCII 숫자 0-패딩 | 헤더 포함 전체 바이트 길이 (`stripLengthHeader=false`) |
| `[8..40)` | 32B | `GUID` | ASCII | `yyyyMMddHHmmssSSS`(17B) + 채널(2B) + 태그(4B) + 순번(9B) |
| `[40..48)` | 8B | `INTERFACE_ID` | ASCII 우측 공백 패딩 | 예: `CARD_AUT`, `BANK_TRF`, `BATCH_TX` |
| `[48..52)` | 4B | `RESPONSE_CODE` | ASCII 우측 공백 패딩 | 요청 `REQ `, 정상 `0000`, 거절 `9001`, 타임아웃 `9999` |
| `[52..72)` | 20B | `CUSTOMER_NAME` | **EUC-KR** 공백 패딩 | 개별부 예시 (한글 1글자 = 2B) |
| `[72..84)` | 12B | `AMOUNT` | ASCII 숫자 0-패딩 | 거래 금액 |
| `[84..)` | 가변 | `MEMO` | **EUC-KR** 가변 | 일반 메모 ~ 3.5MB+ 대용량 본문 |

### 대용량(3~4MB, 최대 10MB) 전문 End-to-End 보호 설계

- **FEP 송수신 & 버퍼**: 8B 길이 프레이밍(최대 10MB 안전 상한) + `AsyncJmsTxLogPublisher` CAS 기반 **32MB 누적 바이트 가드**(초과 시 Drop-On-Full로 코어 거래 메모리 보호)
- **ActiveMQ Artemis LargeMessage**: `>100KB` 대용량 JMS 메시지를 Open-Session(`SessionCallback`)으로 안전 읽기
- **Kafka 토픽별 분리**: 브로커 전역 기본 `1MB` 제한은 유지하고, 복제 채널(`replica.fetch.max.bytes`)과 대용량 로그 토픽(`fep-tx-raw`, `max.message.bytes=10MB`)만 선별 확대 + ZSTD 압축
- **ClickHouse Hot OOM 방어**: Master 목록은 `tx_log_hot` **메타데이터만 집계**해 `raw_payload` 미스캔(7일 조회도 수십 MB 이하), Detail 클릭 시에만 1개 GUID 디코딩 + 브라우저 보호용 2,000자 미리보기 + `:log-bridge` **원클릭 제로버퍼링 스트리밍 다운로드(UTF-8 `.txt` / EUC-KR `.euckr.bin`)**
- **Cold 물리 격리**: `fep-cold-loader` 32MB 누적 바이트 조기 플러시 + ClickHouse와 완전 분리된 `fep-cold-ui` 컨테이너(DuckDB `200MB` 메모리 상한 + Iceberg `snapshot_id` 기반 메타데이터 캐시)

---

## 핵심 기능

- **TCP/IP 연결 유지형 통신 (Netty 4.2 `MultiThreadIoEventLoopGroup` + `NioIoHandler`)**
  - 단일 상시 연결 멀티플렉싱(Head-of-Line Blocking 제거) 및 다중 VAN/대외기관 상시 접속 수용
  - 금융권 표준 **8바이트 ASCII 길이 헤더(헤더 포함/원형 유지)** 프레이밍, Half-Packet·Sticky-Packet 안전 디코딩, `FramingStrategy`로 기관별 교체 가능
  - 단절 감지 시 **Exponential Backoff + Jitter 자동 재연결** 및 인플라이트 요청 즉시 Fail-Fast
  - Netty `IdleStateHandler` 기반 **Heartbeat(`PING` ↔ `PONG`, 길이 헤더 포함/미포함 양쪽 호환)** 및 좀비 소켓 자동 절단/복구
- **EAI(JMS) 연동 (표준 `jakarta.jms`)**
  - 로컬/테스트는 **Embedded ActiveMQ Artemis**로 별도 브로커 설치 없이 즉시 실행
  - 홈서버/운영은 외부 **ActiveMQ Artemis** 또는 **TIBCO EMS** `ConnectionFactory`로 브리지 코드 변경 없이 전환 가능
  - 블로킹 JMS I/O를 `Dispatchers.IO` 및 전용 스레드 풀로 격리하고 `Semaphore`로 과부하 백프레셔 제어
- **통합 거래 로그 파이프라인 (`:log-bridge` + `cold-loader` + ClickHouse/Iceberg)**
  - `modern-fep` 코어 거래 경로에 무영향인 비동기 로깅 (`AsyncJmsTxLogPublisher`)
  - Artemis Non-Exclusive Divert 기반 무중단 미러링 + 장애 시 `DROP` 격리
  - Hot(ClickHouse 7일 TTL + Grafana Master-Detail) & Cold(SeaweedFS/Iceberg/Parquet + 독립 DuckDB 웹 UI) 이원화
- **`:mock-institution` 시뮬레이터 서브모듈**
  - 당발 수신용 Mock 대외기관 TCP Server(`:9000`) + 타발 송신용 Mock VAN TCP Client(`modern-fep:9100`) + Mock 내부 승인계 JMS 워커 + HTTP 제어 API(`:8090`, 10MB WebFlux 코덱 지원)

---

## 기술 스택 및 모듈 구조

- **FEP / Bridge / Mock**: Kotlin `2.4.21` / Java `21` / Spring Boot `4.2.1` (WebFlux, Reactor Netty 4.2, Spring JMS, Spring Kafka, Jackson 3) / Gradle `9.9.4` (`allWarningsAsErrors = true`)
- **Messaging / Streaming**: Apache ActiveMQ Artemis, Apache Kafka `3.9.2` (KRaft, ZSTD)
- **Hot Tier**: ClickHouse `24.8` (Kafka Engine → MV → MergeTree `ZSTD(3)`), Grafana (`grafana-clickhouse-datasource`), Prometheus
- **Cold Tier**: Python `3.12` (`confluent-kafka`, `pyiceberg`, `pyarrow`, `duckdb`, `fastapi`, `uvicorn`), SeaweedFS (`weed mini` S3 + Iceberg REST Catalog)

```text
modern-fep/
├── src/main/kotlin/com/modern/fep/
│   ├── tcp/
│   │   ├── protocol/        # FramingStrategy(8B ASCII), FixedLengthTelegramLayout(52B), HeartbeatProtocol
│   │   ├── exception/       # FepTcpException 계층 (Timeout, NotConnected, ConnectionClosed 등)
│   │   ├── client/          # 당발 NettyPersistentTcpClient, PendingRequestRegistry, Backoff
│   │   └── server/          # 타발 NettyPersistentTcpServer, 세션 관리, Idle 정리
│   ├── eai/jms/             # 당발·타발 EAI 브리지 (Stateless / Stateful)
│   ├── txlog/               # 비동기 거래 원문 로그 발행기 (AsyncJmsTxLogPublisher, 32MB 바이트 가드)
│   └── metrics/             # Prometheus 커스텀 메트릭 및 Actuator 회선 헬스체크
├── mock-institution/        # 서브모듈: Mock 대외기관(:9000) + Mock VAN + Mock 내부승인계 + HTTP API(:8090)
├── log-bridge/              # 서브모듈: Artemis MIRROR.Q → Kafka(ZSTD) 브리지 + 원문 스트리밍 다운로드 API(:8091)
├── cold-loader/             # Python Cold 영역: Kafka→Iceberg/Parquet 로더(loader.py), CLI(query_cold.py), 독립 웹 UI(web_ui.py, :8092)
├── infra/
│   ├── artemis/             # Non-Exclusive Divert & DROP 격리 설정 및 가이드
│   ├── clickhouse/          # 1.5GB 경량 튜닝 XML, Hot DDL(01_fep_tx_logs.sql) 및 가이드
│   ├── cold/                # SeaweedFS + Iceberg + DuckDB Cold 구성 가이드
│   ├── grafana/             # Grafana 프로비저닝 및 대시보드 가이드
│   └── homeserver/          # 16GB RAM 홈서버 공통 인프라 통합 Compose (compose.common.yaml)
├── monitoring/grafana/
│   ├── modern-fep-dashboard.json      # Prometheus 기반 FEP + TxLog + Log-Bridge 운영 대시보드
│   └── fep-txlog-search-dashboard.json # ClickHouse Hot 통합 거래 로그 Master-Detail 조회 대시보드
├── scripts/                 # 검증 하네스(verify.*), EUC-KR 테스트/트래픽 생성기, Hot/Cold 검증 스크립트
├── Dockerfile               # modern-fep 멀티스테이지 빌드
├── compose.yaml             # 앱 스택 배포용 (mock-institution + modern-fep + log-bridge)
└── .env.example             # 홈서버 환경변수 템플릿
```

---

## 로컬 빌드 및 검증 하네스

이 프로젝트는 컴파일 경고 차단(`allWarningsAsErrors = true`), Non-Blocking 아키텍처 가드(`Thread.sleep` / `runBlocking` / Deprecated `NioEventLoopGroup` 차단), Hot/Cold/Grafana 계약 가드, 단위·통합·E2E 테스트(Embedded Artemis · Embedded Kafka · 4MiB 대용량 E2E 포함) 및 `bootJar` 패키징을 한 번에 검증합니다.

- **Windows (PowerShell / CMD)**
  ```powershell
  .\scripts\verify.cmd                  # 전체 검증 (컴파일 + 아키텍처/계약 가드 + 전체 테스트 + bootJar)
  .\scripts\verify.cmd -Mode quick      # 빠른 검증 (컴파일 + 단위/가드 테스트)
  .\scripts\verify.cmd -Mode full -Rerun
  ```
- **macOS / Linux (Bash)**
  ```bash
  ./scripts/verify.sh                   # 전체 검증
  ./scripts/verify.sh quick             # 빠른 검증
  ./scripts/verify.sh full --rerun
  ```
- **Python Cold 영역 단위 검증**
  ```bash
  python -m py_compile cold-loader/schema.py cold-loader/loader.py cold-loader/query_cold.py cold-loader/web_ui.py
  python -m unittest cold-loader/test_cold_loader.py
  ```

---

## 홈서버 배포 및 서비스 포트 구성 (16GB RAM 경량 스택)

홈서버(`4 vCPU / 16GB RAM`) 기준으로 **공통 인프라 스택**과 **앱 스택**을 분리해 배포합니다.

### 1. 공통 인프라 스택 ([infra/homeserver/compose.common.yaml](infra/homeserver/compose.common.yaml))

| 서비스 | 컨테이너명 | 포트 | 메모리 제한 | 역할 |
| --- | --- | --- | --- | --- |
| `artemis` | `activemq-artemis` | `61616`, `8161` | `1g` | EAI 큐 4종 + TxLog Divert(`ORIG.Q` → `MIRROR.Q`) |
| `kafka` | `kafka` | `9092`, `9094` | `4g` | KRaft 브로커 (`fep-tx-raw` 토픽 10MB 분리 + ZSTD) |
| `redpanda-console` | `redpanda-console` | `8081` | `1g` | Kafka 토픽/컨슈머 그룹 웹 콘솔 |
| `clickhouse` | `clickhouse` | `8123`, `19000` | `1.5g` | Hot 7일 거래 로그 DB (Kafka MV + Schema-on-Read 뷰) |
| `seaweedfs` | `seaweedfs` | `8333`, `8181`, `8888` | `512m` | Cold S3 오브젝트 스토리지 + Iceberg REST Catalog |
| `cold-loader` | `fep-cold-loader` | - | `384m` | Kafka → Iceberg/Parquet 마이크로배치 적재기 |
| `cold-ui` | `fep-cold-ui` | `8092` | `384m` | 독립 Cold 장기 거래 로그 웹 검색 UI (DuckDB 200MB 격리) |
| `prometheus` | `prometheus` | `9090` | `1g` | `modern-fep` + `fep-log-bridge` 메트릭 스크래핑 |
| `grafana` | `grafana` | `3000` | `1g` | FEP 운영 모니터링 + ClickHouse Hot 거래 로그 조회 |

> 미사용 DB(`postgres`, `redis`)는 `profiles: ["disabled"]`로 비활성화되어 RAM을 절약합니다.

### 2. 앱 스택 ([compose.yaml](compose.yaml))

```bash
cp .env.example .env
# .env에서 Artemis / Kafka 접속 정보 수정 후 기동
docker compose up -d --build
```

| 서비스 | 컨테이너명 | 포트 | 메모리 제한 | 역할 |
| --- | --- | --- | --- | --- |
| `modern-fep` | `modern-fep` | `8080`, `9100` | `1g` | FEP 코어 (WebFlux/Actuator `:8080`, 타발 TCP `:9100`) |
| `mock-institution` | `mock-institution` | `8090`, `9000` | `512m` | Mock 대외기관(`:9000`) + Mock VAN + Mock 승인계 + HTTP API(`:8090`) |
| `log-bridge` | `fep-log-bridge` | `8091` | `512m` | Artemis `MIRROR.Q` → Kafka(`fep-tx-raw`) 브리지 + 원문 다운로드 API |

---

## 시뮬레이션 테스트 및 파이프라인 검증 스크립트

모든 쉘 스크립트는 `curl`(및 `awk`)만 있으면 동작하며(`jq` 불필요), **실무 52B EUC-KR 고정길이 표준전문**을 사용합니다.

### 1. EUC-KR 고정길이 표준전문 통합 테스트 ([scripts/test-fixed-homeserver.sh](scripts/test-fixed-homeserver.sh))

```bash
chmod +x ./scripts/test-fixed-homeserver.sh

./scripts/test-fixed-homeserver.sh                                # 전체 11개 시나리오 실행 (http://localhost:8090)
./scripts/test-fixed-homeserver.sh all http://oksusu-swamp:8090   # Tailscale 호스트 대상 전체 실행
./scripts/test-fixed-homeserver.sh outbound                       # 당발 EUC-KR 고정길이 정상 거래
./scripts/test-fixed-homeserver.sh inbound                        # 타발 EUC-KR 고정길이 정상 승인
./scripts/test-fixed-homeserver.sh concurrent                     # 당발 10건 + 타발 10건 동시 멀티플렉싱
./scripts/test-fixed-homeserver.sh large                          # 3.5MB 대용량 EUC-KR 당발/타발 왕복 검증
./scripts/test-fixed-homeserver.sh load http://localhost:8090 100 # 대시보드/파이프라인 검증용 트래픽 100건 생성
```

### 2. 상시 트래픽 생성기 ([scripts/traffic-generator-homeserver.sh](scripts/traffic-generator-homeserver.sh))

정상(`0000`)·지연(`150~600ms`)·거절(`9001`)·무응답(`NO_RES`)과 간헐적 **3.5MB 대용량(`BATCH_TX`/`BATCH_IN`)** 거래를 지속적으로 발생시킵니다.

```bash
./scripts/traffic-generator-homeserver.sh                                 # 1초 간격 무한, 100건마다 3.5MB 1건
./scripts/traffic-generator-homeserver.sh http://localhost:8090 0.5       # 2 TPS 무한 실행
./scripts/traffic-generator-homeserver.sh http://localhost:8090 1 300 50  # 300건 발행, 50건마다 3.5MB 1건
./scripts/traffic-generator-homeserver.sh http://localhost:8090 1 0 0     # 대용량 없이 일반 트래픽만 무한 실행
```

### 3. Hot(ClickHouse) / Cold(Iceberg) 파이프라인 검증 스크립트

```bash
./scripts/verify-clickhouse-hot.sh   # ClickHouse 튜닝, 적재 건수, EUC-KR Schema-on-Read, ZSTD 압축률 확인
./scripts/verify-cold-iceberg.sh     # SeaweedFS S3/Iceberg 스냅샷, Parquet 파일 목록, DuckDB 슬라이싱 조회 확인
```

### 4. 주요 HTTP API 직접 호출 예시

```bash
# 1) Mock 회선 연결 상태 및 송수신 통계 확인
curl http://localhost:8090/api/status

# 2) 당발 EUC-KR 고정길이 표준전문 발송
curl -X POST http://localhost:8090/api/core/outbound/send-fixed \
  -H "Content-Type: application/json" \
  -d '{"interfaceId":"BANK_TRF","customerName":"홍길동","amount":50000,"memo":"당발계좌이체"}'

# 3) 타발 EUC-KR 고정길이 표준전문 발송
curl -X POST http://localhost:8090/api/van/send-fixed \
  -H "Content-Type: application/json" \
  -d '{"interfaceId":"CARD_AUT","customerName":"김신한","amount":12000,"memo":"스타벅스강남"}'

# 4) 대용량 원문 스트리밍 다운로드 (Hot: :8091 / Cold: :8092)
curl -OJ "http://localhost:8091/api/logs/download?guid=<32B_GUID>&direction=OUTBOUND_RES&encoding=utf8"
curl -OJ "http://localhost:8092/api/cold/download?guid=<32B_GUID>&direction=OUTBOUND_RES&encoding=euckr"
```

---

## 모니터링 및 통합 거래 로그 조회 화면

### 1. Prometheus / Grafana 운영 대시보드
- **엔드포인트**: `http://<host>:8080/actuator/prometheus` (`modern-fep`), `http://<host>:8091/actuator/prometheus` (`fep-log-bridge`)
- **대시보드 Import**: [monitoring/grafana/modern-fep-dashboard.json](monitoring/grafana/modern-fep-dashboard.json)

| 메트릭명 (Prometheus) | 타입 | 설명 |
| --- | --- | --- |
| `fep_tcp_client_connected` / `_pending_requests` | Gauge | 당발 소켓 연결 상태(`1`/`0`) 및 응답 대기 인플라이트 수 |
| `fep_tcp_client_requests_total` / `_request_duration_seconds` | Counter / Histogram | 당발 TPS·오류율 및 대외기관 TCP 왕복 지연(P50/P95/P99) |
| `fep_tcp_client_reconnects_total` / `_heartbeats_total` | Counter | 당발 자동 재연결 횟수 및 Heartbeat(`sent`/`received`) |
| `fep_tcp_server_running` / `_active_connections` | Gauge | 타발 TCP Server 상태 및 접속 중인 VAN 상시 소켓 수 |
| `fep_tcp_server_frames_total` / `_idle_evictions_total` | Counter | 타발 프레임 송수신 수 및 좀비 클라이언트 절단 횟수 |
| `fep_eai_outbound_messages_total` / `fep_eai_inbound_messages_total` | Counter | EAI 당발·타발 브리지 처리량 (지연시간 Histogram 포함) |
| `fep_txlog_events_total` / `_buffer_size` / `_buffer_bytes` | Counter / Gauge | 비동기 거래 로그 발행/드롭 건수 및 인메모리 버퍼 점유량 |
| `fep_logbridge_messages_total` | Counter | `:log-bridge` Artemis → Kafka 브리지 처리·오류 건수 |

### 2. Grafana Hot 통합 거래 로그 조회 (ClickHouse)
- **대시보드 Import**: [monitoring/grafana/fep-txlog-search-dashboard.json](monitoring/grafana/fep-txlog-search-dashboard.json)
- 최근 7일 거래 로그의 KPI, TPS·지연시간 추이, 인터페이스×응답코드 통계, **Master(GUID별 메타데이터 1행 요약) → Detail(행 클릭 시 REQ/RES EUC-KR 디코딩 + 원클릭 UTF-8/EUC-KR 원문 다운로드)** 를 제공합니다.

### 3. 독립 Cold 장기 거래 로그 웹 검색 UI (`cold-ui`)
- **URL**: `http://<host>:8092`
- ClickHouse Hot 리소스와 물리적으로 격리된 경량 웹 UI(FastAPI + PyIceberg + DuckDB `200MB` 메모리 제한 + 스냅샷 메타데이터 캐시)로, 기간·인터페이스·응답코드·방향·GUID 조건으로 Iceberg/Parquet 장기 보관 로그를 Master-Detail 조회하고 원문 파일을 스트리밍 다운로드할 수 있습니다.

---

## 상세 가이드 및 주요 설정 파일

- [AGENT.md](AGENT.md): 프로젝트 아키텍처 결정, 코딩/테스트 불변식 및 검증 하네스 가이드
- [infra/artemis/README.md](infra/artemis/README.md): ActiveMQ Artemis Non-Exclusive Divert 및 장애 격리 설정 가이드
- [infra/clickhouse/README.md](infra/clickhouse/README.md): ClickHouse Hot 1.5GB 경량 튜닝 및 Schema-on-Read DDL 가이드
- [infra/cold/README.md](infra/cold/README.md): SeaweedFS S3/Iceberg REST + `cold-loader` + `cold-ui` 운영 가이드
- [infra/grafana/README.md](infra/grafana/README.md): Grafana ClickHouse 플러그인 및 대시보드 프로비저닝 가이드
- [src/main/resources/application.properties](src/main/resources/application.properties): 기본 프로파일 (Embedded Artemis + 외부 TCP/JMS 안전 기본값)
- [src/main/resources/application-homeserver.properties](src/main/resources/application-homeserver.properties): 홈서버 프로파일 (`spring.artemis.mode=native`, 당발·타발 및 비동기 TxLog 활성화)
