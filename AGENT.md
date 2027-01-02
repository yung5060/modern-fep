# AGENT.md

## 1. 프로젝트 개요

- **프로젝트명**: `modern-fep`
- **목적**: 레거시 금융권에서 사용하는 **FEP(Front-End Processor)**를 Spring Boot, Kotlin Coroutines, Spring WebFlux(Netty) 기반으로 구현한다.
- **현재 구현 목표 (1차 스코프)**: 금융권 FEP에서 가장 많이 사용되는 **TCP/IP 소켓 연결 유지형(Persistent / Keep-Alive) 통신 기능** 구현에 집중한다.

---

## 2. 기술 스택 및 환경

- **Language**: Kotlin `2.4.21`
- **JDK**: Java `21`
- **Framework**: Spring Boot `4.2.1`
- **Reactive / Network**: Spring WebFlux, Reactor Netty (`reactor-netty-core`), Netty (`netty-handler`)
- **EAI / Messaging (JMS)**: Spring JMS + Apache ActiveMQ Artemis (`spring-boot-starter-artemis`, `artemis-jakarta-server` — Embedded 경량 JMS 브로커, 표준 `jakarta.jms` 기반으로 추후 TIBCO EMS `ConnectionFactory` 교체 용이)
- **Observability**: Spring Boot Actuator + Micrometer Prometheus (`spring-boot-starter-actuator`, `micrometer-registry-prometheus`, `/actuator/prometheus` · `/actuator/health`)
- **Concurrency**: Kotlin Coroutines (`kotlinx-coroutines-core`, `kotlinx-coroutines-reactor`, `reactor-kotlin-extensions`)
- **Serialization**: Jackson 3 (`tools.jackson.module:jackson-module-kotlin`)
- **Build Tool**: Gradle Kotlin DSL (`build.gradle.kts`, Gradle Wrapper `9.9.4`)
- **Base Package**: `com.modern.fep`

---

## 3. 확정된 TCP/IP 연결 유지형 아키텍처 (1차: 대외기관 접속용 TCP Client)

- **패키지 구조**
  - `com.modern.fep.tcp.protocol`: `FramingStrategy`(기본 `AsciiLengthFieldFramingStrategy` — 8바이트 ASCII 전체 전문길이 헤더, `lengthIncludesHeader=true`, `stripLengthHeader=false` 원문 보존, 기본 안전 상한 10MB), `CorrelationIdExtractor`(기본 `FixedOffsetCorrelationIdExtractor(offset=8, length=32)`), `HeartbeatProtocol`(기본 `FixedPayloadHeartbeatProtocol` — `PING`/`PONG` 및 길이 헤더 포함 형태 자동 인식), `FixedLengthTelegramLayout`(실무 금융 표준 EUC-KR 52B 공통부 + 32B 고정 개별부 + 가변 메모: `[0..8) TOTAL_LENGTH`, `[8..40) GUID 32B(yyyyMMddHHmmssSSS+채널2+태그4+순번9)`, `[40..48) INTERFACE_ID`, `[48..52) RESPONSE_CODE`, `[52..72) CUSTOMER_NAME(EUC-KR 20B)`, `[72..84) AMOUNT(12B)`, `[84..) MEMO(EUC-KR)`)
  - `com.modern.fep.tcp.exception`: `FepTcpException` 계층 (`FepNotConnectedException`, `FepConnectionClosedException`, `FepRequestTimeoutException`, `FepDuplicateCorrelationIdException`, `FepFrameException`)
  - `com.modern.fep.tcp.client`: `FepTcpClient`, `NettyPersistentTcpClient`(Netty 4.2 `MultiThreadIoEventLoopGroup` + `NioIoHandler` + Kotlin Coroutines), `PendingRequestRegistry`, `ExponentialBackoffPolicy`, `ConnectionState`, `FepTcpClientProperties`, `FepTcpClientConfiguration`
- **통신 및 동시성 모델**
  - 단일 상시 TCP 연결 위에서 거래고유번호(Correlation ID) 기반 비동기 멀티플렉싱(`CompletableDeferred`)으로 요청-응답 매칭
  - 단일 코루틴 연결 감독 루프를 통해 중복 소켓 생성을 방지하고 Exponential Backoff + Jitter 자동 재연결 수행
  - Netty `IdleStateHandler` 기반 Write Idle 시 Heartbeat 송신 및 Reader Idle 초과(좀비 연결) 시 소켓 자동 절단 후 재연결
  - 요청별 `withTimeout` 제어, 타임아웃/종료 시 레지스트리 자동 정리 및 소켓 단절 시 대기 요청 즉시 Fail-Fast
- **Spring 설정**
  - `fep.tcp.client.enabled=true`일 때 기본 빈과 `SmartLifecycle` 자동 등록 (기본값 `false`)

### 3-1. EAI(JMS) ↔ FEP 당발(Outbound) 브리지 (`com.modern.fep.eai.jms`)
- **패키지 구조**
  - `FepEaiJmsProperties` / `EaiBridgeMode`: `fep.eai.jms.*` 설정 (`enabled`, `mode=STATEFUL|STATELESS`, `requestQueue`, `responseQueue`, `listenerConcurrency`, `maxInFlightRequests`, `requestTimeout`, `stateless.*`)
  - `JmsMessageCodec`: `BytesMessage`(기본) / `TextMessage` 페이로드 추출 및 `FEP_STATUS` / `FEP_ERROR_CODE` / `FEP_ERROR_MESSAGE` 표준 응답 헤더 규약
  - `JmsResponsePublisher` / `SpringJmsResponsePublisher`: `Dispatchers.IO`로 블로킹 JMS 송신 격리, `JMSReplyTo` 우선 라우팅 및 고정 응답 큐 폴백
  - `OutboundJmsMessageHandler`: `STATEFUL` / `STATELESS` 브리지 공통 진입 인터페이스
  - `OutboundJmsToTcpBridge` (`mode=STATEFUL`): JMS 리스너 스레드에서 즉시 페이로드/헤더 추출 후 `Semaphore(maxInFlightRequests)` 백프레셔를 적용해 코루틴으로 비동기 위임 → `FepTcpClient.send()` → 정상/오류 JMS 응답 회신
  - `StatelessJmsTcpBridge` (`mode=STATELESS`, 금융권 eLink 패턴 1): GUID 인메모리 바인딩 없이 송신 전용 스레드 풀(`fep-stateless-sender-*`)과 수신 전용 스레드 풀(`fep-stateless-receiver-*`)을 완전 분리해 패스스루 처리 (`FepTcpClient.sendFireAndForget()` + `setInboundMessageListener()`). 타임아웃·지연 추적은 앞단(계정계/EAI)에 위임
  - `OutboundJmsListener` / `FepEaiJmsConfiguration`: `fep.eai.jms.enabled=true`일 때 전용 `DefaultJmsListenerContainerFactory`와 `@JmsListener` 자동 등록
- **경량 브로커 구성**: 로컬/테스트 환경은 `spring.artemis.mode=embedded` (`artemis-jakarta-server`, 인메모리)로 별도 브로커 설치 없이 동작하며, 운영 환경에서는 TIBCO EMS `ConnectionFactory`로 교체 가능

### 3-2. 타발(Inbound) TCP Server 및 EAI(JMS) 브리지 (`com.modern.fep.tcp.server`, `com.modern.fep.eai.jms.inbound`)
- **타발 TCP Server (`com.modern.fep.tcp.server`)**
  - `FepTcpServer` / `NettyPersistentTcpServer`: Netty 4.2 `ServerBootstrap` + `MultiThreadIoEventLoopGroup(NioIoHandler)` 기반 다중 VAN/대외기관 상시 접속 수용, `channelId`별 활성 세션 관리, `FramingStrategy` 재사용, Heartbeat(`PING` → `PONG`) 자동 응답 및 `READER_IDLE` 초과 좀비 클라이언트 정리
  - `FepTcpServerProperties` / `FepTcpServerConfiguration`: `fep.tcp.server.enabled=true`일 때 서버 빈 및 `SmartLifecycle` 자동 등록 (기본값 `false`)
- **타발 EAI(JMS) 브리지 (`com.modern.fep.eai.jms.inbound`)**
  - 전용 타발 큐 분리: `FEP.INBOUND.REQ.Q` (FEP → 내부 승인계/계정계), `FEP.INBOUND.RES.Q` (내부 → FEP)
  - `StatelessInboundTcpToJmsBridge` (`fep.eai.jms.inbound.mode=STATELESS`, 기본값): GUID 인메모리 바인딩 없이 수신 전용 스레드 풀(`fep-inbound-receiver-*`)과 송신 전용 스레드 풀(`fep-inbound-sender-*`)을 완전 분리하고 `FEP_SOURCE_CHANNEL_ID` 헤더로 원 VAN 소켓 라우팅
  - `StatefulInboundTcpToJmsBridge` (`fep.eai.jms.inbound.mode=STATEFUL`): `PendingRequestRegistry` + `withTimeout`으로 내부 지연 감지 및 선택적 `InboundTimeoutResponseFactory`로 VAN 타임아웃 거절 전문 자동 회신
  - `InboundJmsResponseListener` / `FepInboundEaiJmsConfiguration`: `fep.eai.jms.inbound.enabled=true`일 때 전용 `fepInboundJmsListenerContainerFactory` 및 `@JmsListener` 자동 등록

### 3-3. Mock 대외기관 시뮬레이터 및 홈서버 배포 (`:mock-institution`, Docker Compose)
- **Gradle 서브모듈 (`mock-institution/`, 패키지 `com.modern.fep.mock`)**
  - `MockExternalTcpServer` (포트 `9000`): `modern-fep` 당발 TCP Client 접속 수용, `PING`/`PONG` Heartbeat, 전문 본문 기반 시뮬레이션(`DELAY:<ms>:`, `DROP`, `DISCONNECT`) 지원
  - `MockVanTcpClient` (대상 `modern-fep:9100`): 타발 TCP Server에 상시 연결하여 VAN 승인 요청 송신
  - `MockCoreApprovalSimulator` (`mock.institution.core-simulator.enabled=true`): 타발 `FEP.INBOUND.REQ.Q`를 소비해 `FEP_SOURCE_CHANNEL_ID`와 `JMSCorrelationID`를 유지하며 `FEP.INBOUND.RES.Q`로 자동 승인/지연(`DELAY:<ms>:`)/거절(`DECLINE`)/무응답(`DROP`) 회신, 및 당발 테스트 발행(`FEP.OUTBOUND.REQ.Q` → `FEP.OUTBOUND.RES.Q` 수신) 지원
  - `MockControlController` (포트 `8090`): `GET /api/status`, `POST /api/server/config`, `POST /api/server/disconnect-all`, `POST /api/core/config`, `POST /api/core/outbound/send`, `POST /api/core/outbound/send-fixed`, `POST /api/van/send`, `POST /api/van/send-fixed`
- **컨테이너 및 홈서버 배포**
  - `Dockerfile` (`modern-fep`), `mock-institution/Dockerfile`, `compose.yaml`, `.env.example`, `application-homeserver.properties`
  - 홈서버 기존 `activemq-artemis(61616)` 컨테이너와 연동해 `docker compose up -d --build`로 동시 기동

### 3-4. 관측성 및 Prometheus 메트릭 (`com.modern.fep.metrics`)
- `FepMetrics` / `FepObservabilityConfiguration`: `/actuator/prometheus` 스크래핑 엔드포인트와 Spring Boot 4 `HealthIndicator`(`org.springframework.boot.health.contributor`) 등록
- 노출 커스텀 메트릭: `fep_tcp_client_*` (연결상태, 대기건수, 요청수, 지연 히스토그램, 재연결, Heartbeat), `fep_tcp_server_*` (기동상태, 활성 VAN 세션 수, 송수신 프레임, Heartbeat ACK, 좀비 절단), `fep_eai_outbound_*`, `fep_eai_inbound_*`, `fep_txlog_*` (버퍼 적재량, 발행·폐기·실패 건수)

### 3-5. 비동기 거래 원문 로그 발행 (`com.modern.fep.txlog`, Step 1-B)
- `FepTxLogEvent` / `FepTxLogDirection` (`OUTBOUND_REQ`, `OUTBOUND_RES`, `INBOUND_REQ`, `INBOUND_RES`) / `FepTxLogHeaders`
- `FepTxLogProperties` (`fep.txlog.*`, 기본 `enabled=false`, 큐 `FEP.TX.LOG.ORIG.Q`, 버퍼 `4096`, 워커 `1`, TTL `10m`, `NON_PERSISTENT` 기본)
- `AsyncJmsTxLogPublisher` / `JmsTxLogTransport` / `FepTxLogConfiguration`:
  - Netty EventLoop 및 온라인 거래 스레드를 절대 블로킹하지 않는 유계 버퍼(`Channel.trySend`) 기반 비동기 발행 (포화 시 즉시 폐기, 브로커 장애 시 예외 격리)
  - EUC-KR 원문 바이트를 문자열 변환·JSON·Base64·압축 없이 순수 `BytesMessage`로 원본 큐에 적재하고 최소 실행 메타데이터(`FEP_LOG_DIRECTION`, `FEP_LOG_GUID`, `FEP_LOG_CHANNEL_ID`, `FEP_LOG_EVENT_TIME_MS`, `FEP_LOG_ELAPSED_MS`, `FEP_LOG_PAYLOAD_SIZE`)만 JMS Property로 부착
  - `NettyPersistentTcpClient` 및 `NettyPersistentTcpServer` 송수신 지점 후킹 (Heartbeat `PING`/`PONG` 자동 제외, `STATEFUL`/`STATELESS` 공통 지원)

### 3-6. ActiveMQ Artemis 로그 큐 무영향 복제 구성 (`infra/artemis/`, Step 2)
- `infra/artemis/fep-txlog-divert.properties` / `infra/artemis/README.md`:
  - TIBCO EMS `Bridge` 패턴을 Artemis Non-Exclusive `Divert`(`fep-tx-log-mirror-divert`: `FEP.TX.LOG.ORIG.Q` → `FEP.TX.LOG.MIRROR.Q`)로 재현
  - 복제 큐에 `addressFullMessagePolicy=DROP`, `maxSizeBytes=52428800`(50MB), `maxSizeMessages=50000`, `expiryAddress=`(즉시 폐기)를 적용해 복제 큐 포화 시에도 원본 큐(`ORIG.Q`)와 온라인 FEP에 역압이 전파되지 않도록 격리
  - 기존 홈서버 `artemis_data` 볼륨 초기화 없이 `artemis run --properties /opt/artemis-config/fep-txlog-divert.properties`로 무중단 오버라이드 적용 가능 (`ArtemisTxLogDivertIntegrationTest`에서 실제 `.properties` 파일 파싱·복제·DROP 격리·만료 즉시 폐기 검증)

### 3-7. ActiveMQ 복제 큐 ↔ Kafka(`fep-tx-raw`) 경량 ZSTD 브릿지 (`:log-bridge`, Step 3)
- **Gradle 서브모듈 (`log-bridge/`, 패키지 `com.modern.fep.logbridge`)**
  - `JmsToKafkaLogBridge` / `TxLogEnvelope` / `TxLogEnvelopeMapper` / `LogBridgeMetrics`
  - `FEP.TX.LOG.MIRROR.Q`에서 `BytesMessage`를 소비해 앞 24B 공통부(`guid`, `interface_id`, `response_code`)와 JMS 실행 메타데이터만 슬라이싱하고 EUC-KR 본문은 무변환 `raw_payload_b64`로 감싼 단일 라인 `JSONEachRow` Envelope 생성
  - Kafka Producer(`compression.type=zstd`, `batch.size=65536`, `linger.ms=10`, `max.request.size=5MB`, `buffer.memory=16MB`, 파티션 키=`guid`)로 `fep-tx-raw` 토픽에 고속 배치 발행
  - 경량 컨테이너 리소스 제한: `log-bridge/Dockerfile` (`-Xms128m -Xmx256m`), `compose.yaml` (`cpus: "0.5"`, `memory: 384m`, `/actuator/prometheus` 포트 `8091`)

### 3-8. Hot 영역 ClickHouse DB 자동 적재 및 Schema-on-Read (`infra/clickhouse/`, Step 4)
- `infra/clickhouse/config.d/homeserver-lightweight.xml`: 16GB 홈서버 경량 튜닝 (`cpus: "1.0"`, `memory: 1.5g`, 내부 상한 1.2GB, `mark_cache_size=128MB`, `trace_log`/`metric_log`/`query_thread_log` 등 내부 시스템 로그 비활성화, `kafka.auto_offset_reset=earliest`)
- `infra/clickhouse/initdb/01_fep_tx_logs.sql`: 별도 커넥터 없이 ClickHouse `Kafka` 엔진(`kafka:29092`, `fep-tx-raw`, `JSONEachRow`) → `Materialized View` (`tryBase64Decode(raw_payload_b64)`) → `MergeTree` (`fep_logs.tx_log_hot`, ZSTD(3) 원문 바이트 저장, 일별 파티션, 7일 TTL, `guid` bloom_filter 인덱스) + Schema-on-Read 뷰 `fep_logs.v_tx_log_decoded` (`substring` 1-indexed EUC-KR 바이트 슬라이싱 + `convertCharset(..., 'EUC-KR', 'UTF-8')`)
- 포트 충돌 회피: 호스트 `8123:8123`(HTTP), `19000:9000`(Native TCP, `mock-institution:9000` 회피)
- `scripts/verify-clickhouse-hot.sh` 및 `ClickHouseHotSchemaGuardTest`로 XML/DDL 오프셋 정합성 상시 검증

### 3-9. Cold 영역 SeaweedFS + Apache Iceberg + DuckDB (`cold-loader/`, `infra/cold/`, Step 5)
- **SeaweedFS (`weed mini`)**: `chrislusf/seaweedfs:latest` 올인원 초경량 S3(`8333`) + Iceberg REST Catalog(`8181`), `cpus: "0.5"`, `memory: 512m` (Spark/Flink/Trino 미사용)
- **경량 Python `PyIceberg` 마이크로배치 적재기 (`cold-loader/`)**: `cpus: "0.5"`, `memory: 384m`, Kafka `fep-tx-raw` 독립 컨슈머 그룹(`iceberg_fep_tx_cold_v1`) 병렬 소비 → 소파일 방지 마이크로배치(500건 또는 30초마다 1개 ZSTD Parquet 커밋) → `base64.b64decode` 순수 `BinaryType` 원문 바이트로 `fep_cold.tx_log_cold`(`event_date` 일별 파티션) 적재 후 Kafka 수동 오프셋 커밋
- **DuckDB 온디맨드 조회 (`cold-loader/query_cold.py`, `scripts/verify-cold-iceberg.sh`)**: `euckr_slice`/`euckr_amount` UDF로 Iceberg ZSTD Parquet에서 EUC-KR 바이트 오프셋 슬라이싱 조회 및 `ColdTierContractGuardTest`로 오프셋·리소스 계약 검증

### 3-10. Grafana 통합 거래 로그 조회 화면 & 최종 홈서버 구성 (`monitoring/grafana/`, `infra/homeserver/`, Step 6)
- `monitoring/grafana/fep-txlog-search-dashboard.json`: Grafana 공식 ClickHouse 플러그인(`grafana-clickhouse-datasource`) 기반 통합 거래 로그 검색 대시보드 — 기간·인터페이스ID·응답코드·방향·GUID 필터 변수, TPS·P50/P95/P99 응답시간 차트, `fep_logs.v_tx_log_decoded` 기반 EUC-KR 한글 디코딩 + 전체 원문 평문(`raw_payload_text`) 검색 테이블
- `monitoring/grafana/modern-fep-dashboard.json`: 기존 Prometheus 운영 대시보드에 `fep_txlog_events_total`, `fep_txlog_buffer_size`, `fep_logbridge_messages_total` 패널 확장
- `infra/homeserver/compose.common.yaml` / `infra/grafana/README.md`: Step 1~6 전체 통합 홈서버 공통 Compose(`postgres`/`redis` `profiles: ["disabled"]`, 전 신규 서비스 `cpus`·`memory` 상한 명시, ClickHouse/Prometheus 데이터소스 자동 프로비저닝) 및 `GrafanaDashboardGuardTest`로 JSON·프로비저닝 정합성 검증

---

## 4. 핵심 설계 및 구현 원칙

1. **Non-Blocking / Event-Loop 준수**
   - WebFlux(Netty) 기반이므로 Netty EventLoop 스레드를 블로킹하는 호출(`Thread.sleep`, 블로킹 소켓/I/O 등)을 금지한다.
   - 비동기 제어 흐름은 **Kotlin Coroutines**(`suspend`, `CoroutineScope`, `CompletableDeferred`, `Channel`, `withTimeout` 등)와 Reactor Netty / Netty 비동기 I/O를 조합해 구현한다.

2. **TCP/IP 소켓 연결 유지형(Persistent Socket) 통신 중심**
   - 금융권 FEP의 핵심인 대외기관/레거시 시스템과의 상시 TCP/IP 소켓 연결 유지에 집중한다.
   - 향후 구현 시 아래 요소를 핵심 관심사로 다룬다:
     - 소켓 연결 수명주기 관리 (초기 연결, 단절 감지, 자동 재연결, 우아한 종료)
     - 연결 유지 확인 (TCP Keep-Alive 옵션, Idle 감지 및 Heartbeat/폴링 처리)
     - TCP 스트림 프레이밍 (패킷 분할·병합 처리를 위한 Netty `ChannelPipeline` 인코더/디코더)
     - 연결 유지형 소켓 상의 요청-응답 비동기 매칭(거래고유번호/Correlation Key) 및 타임아웃 제어

3. **최소 의존성 유지**
   - 현재 스코프에 꼭 필요한 라이브러리만 Gradle에 유지한다.
   - DB, 메시지 브로커, 모니터링 등 추가 인프라 의존성은 명시적인 요구사항이 생길 때 도입한다.

---

## 5. 검증 하네스 및 완료 기준 (Verification Harness & DoD)

모든 코드·설정 변경은 아래 OS별 단일 검증 스크립트를 통해 검증한다.

- **Windows (PowerShell / CMD)**
  - 전체 검증(권장 / 작업 완료 전 필수): `.\scripts\verify.cmd` (또는 `powershell -ExecutionPolicy Bypass -File .\scripts\verify.ps1`)
  - 빠른 검증(컴파일 + 단위·아키텍처 가드 테스트): `.\scripts\verify.cmd -Mode quick`
  - 캐시 무시 강제 재실행: `.\scripts\verify.cmd -Mode full -Rerun`
- **macOS / Linux (Bash)**
  - 전체 검증(권장 / 작업 완료 전 필수): `./scripts/verify.sh`
  - 빠른 검증(컴파일 + 단위·아키텍처 가드 테스트): `./scripts/verify.sh quick`
  - 캐시 무시 강제 재실행: `./scripts/verify.sh full --rerun`

### 하네스가 자동 강제하는 불변식 (Invariants)
1. **경고 없는 컴파일 (`allWarningsAsErrors = true`)**: Kotlin 컴파일 경고·Deprecated API 사용을 빌드 오류로 차단한다.
2. **Non-Blocking 아키텍처 가드 (`FepArchitectureGuardTest`)**:
   - `src/main/kotlin` 내 `Thread.sleep(...)` 및 `runBlocking` 호출 금지
   - Netty 4.1 Deprecated `NioEventLoopGroup` 사용 금지 (Netty 4.2 `MultiThreadIoEventLoopGroup(..., NioIoHandler.newFactory())` 사용)
   - 모든 프로덕션 파일은 `com.modern.fep` 하위 패키지 준수
   - 기본 `application.properties`는 `fep.tcp.client.enabled=false`, `fep.eai.jms.enabled=false`, `fep.tcp.server.enabled=false`, `fep.eai.jms.inbound.enabled=false`, `fep.txlog.enabled=false` 안전 기본값 유지
3. **전체 테스트 및 패키징 검증 (`full` 모드)**:
   - 단위 테스트 + 아키텍처 가드 + 실제 Netty TCP 소켓 통합 테스트 + Embedded Artemis E2E 테스트 + `bootJar` 실행 JAR 패키징 통과
   - JUnit 결과 0건(실수로 테스트 스킵) 또는 실패·오류 1건 이상 시 Exit Code 비정상 종료

---

## 6. 에이전트 작업 지침

- 현재 단계에서는 **TCP/IP 소켓 연결 유지형 통신 및 EAI(JMS) 연동 기능**에 집중하며, 명시되지 않은 금융 전문 규격(바이트 레이아웃, 인코딩 방식, 기관별 헤더 규격 등)이나 부가 기능은 임의로 가정하지 말고 사용자와 합의한 뒤 구현한다.
- **완료 기준(Definition of Done)**: 코드 또는 설정을 변경한 뒤 완료를 보고하기 전에 반드시 현재 OS에 맞는 검증 하네스(`.\scripts\verify.cmd` 또는 `./scripts/verify.sh`)의 `full` 모드를 실행해 Exit Code `0`과 테스트 실패 `0`건을 확인한다.
- 새로운 아키텍처 결정, 전문 스펙, 실행 방법이 확정되면 이 `AGENT.md`도 함께 최신 상태로 유지한다.
