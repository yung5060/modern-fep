# modern-fep

**Spring Boot 4.2 + Kotlin Coroutines + WebFlux(Netty 4.2) + JMS(ActiveMQ Artemis / TIBCO EMS 호환)** 기반으로 구현한 현대적 금융권 **FEP(Front-End Processor)** 프로젝트입니다.

레거시 금융권 대외계(eLink + TIBCO EMS 등)에서 널리 사용되는 **TCP/IP 소켓 연결 유지형(Persistent / Keep-Alive) 통신**과 **EAI(JMS) 당발·타발 연동**을 논블로킹 Netty 4.2와 Kotlin Coroutines로 깔끔하게 재구성했습니다.

---

## 전체 아키텍처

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

---

## 핵심 기능

- **TCP/IP 연결 유지형 통신 (Netty 4.2 `MultiThreadIoEventLoopGroup` + `NioIoHandler`)**
  - 단일 상시 연결 멀티플렉싱(Head-of-Line Blocking 제거) 및 다중 VAN/대외기관 상시 접속 수용
  - 금융권 표준 **4바이트 ASCII 숫자 길이 헤더 프레이밍** (길이 헤더 포함/미포함 설정 가능, Half-Packet·Sticky-Packet 안전 디코딩, `FramingStrategy`로 기관별 교체 가능)
  - 단절 감지 시 **Exponential Backoff + Jitter 자동 재연결** 및 인플라이트 요청 즉시 Fail-Fast
  - Netty `IdleStateHandler` 기반 **Heartbeat(`PING` ↔ `PONG`)** 및 좀비(Half-Open) 소켓 자동 절단/복구
- **EAI(JMS) 연동 (표준 `jakarta.jms`)**
  - 로컬/테스트는 **Embedded ActiveMQ Artemis**로 별도 브로커 설치 없이 즉시 실행
  - 홈서버/운영은 외부 **ActiveMQ Artemis** 또는 **TIBCO EMS** `ConnectionFactory`로 브리지 코드 변경 없이 전환 가능
  - 블로킹 JMS I/O를 `Dispatchers.IO` 및 전용 스레드 풀로 격리하고 `Semaphore`로 과부하 백프레셔 제어
- **`:mock-institution` 시뮬레이터 서브모듈**
  - 당발 수신용 Mock 대외기관 TCP Server(`:9000`) + 타발 송신용 Mock VAN TCP Client(`modern-fep:9100`) + HTTP 제어 API(`:8090`)

---

## 기술 스택 및 모듈 구조

- **Language / Runtime**: Kotlin `2.4.21` / Java `21`
- **Framework**: Spring Boot `4.2.1` (WebFlux, Reactor Netty, Spring JMS, Jackson 3)
- **Messaging**: Apache ActiveMQ Artemis (`spring-boot-starter-artemis`, `artemis-jakarta-server`)
- **Build**: Gradle `9.9.4` (Kotlin DSL, `allWarningsAsErrors = true`)

```text
modern-fep/
├── src/main/kotlin/com/modern/fep/
│   ├── tcp/
│   │   ├── protocol/        # FramingStrategy(4B ASCII), CorrelationIdExtractor, HeartbeatProtocol
│   │   ├── exception/       # FepTcpException 계층 (Timeout, NotConnected, ConnectionClosed 등)
│   │   ├── client/          # 당발 NettyPersistentTcpClient, PendingRequestRegistry, Backoff
│   │   └── server/          # 타발 NettyPersistentTcpServer, 세션 관리, Idle 정리
│   └── eai/jms/
│       ├── ...              # 당발 브리지 (OutboundJmsToTcpBridge, StatelessJmsTcpBridge)
│       └── inbound/         # 타발 브리지 (StatelessInboundTcpToJmsBridge, StatefulInboundTcpToJmsBridge)
├── mock-institution/        # 독립 서브모듈: Mock 대외기관 TCP Server(:9000) + Mock VAN Client + REST API(:8090)
├── scripts/                 # 크로스플랫폼 검증 하네스 (verify.cmd / verify.ps1 / verify.sh)
├── Dockerfile               # modern-fep 멀티스테이지 빌드
├── compose.yaml             # 홈서버 배포용 (modern-fep + mock-institution)
└── .env.example             # 홈서버 환경변수 템플릿
```

---

## 로컬 빌드 및 검증 하네스

이 프로젝트는 컴파일 경고 차단(`allWarningsAsErrors = true`), Non-Blocking 아키텍처 가드(`Thread.sleep` / `runBlocking` / Deprecated `NioEventLoopGroup` 차단), 단위·통합·E2E 테스트 및 `bootJar` 패키징을 한 번에 검증하는 하네스를 제공합니다.

- **Windows (PowerShell / CMD)**
  ```powershell
  .\scripts\verify.cmd                  # 전체 검증 (컴파일 + 아키텍처 가드 + 전체 테스트 + bootJar)
  .\scripts\verify.cmd -Mode quick      # 빠른 검증 (컴파일 + 단위/가드 테스트)
  .\scripts\verify.cmd -Mode full -Rerun
  ```
- **macOS / Linux (Bash)**
  ```bash
  ./scripts/verify.sh                   # 전체 검증
  ./scripts/verify.sh quick             # 빠른 검증
  ./scripts/verify.sh full --rerun
  ```

---

## 홈서버 배포 및 테스트 가이드 (Docker Compose)

### 1. 사전 준비 (ActiveMQ Artemis)
홈서버에 `apache/activemq-artemis` 컨테이너(포트 `61616`, 웹 콘솔 `8161`)가 실행 중이고 아래 4개 큐가 준비되어 있어야 합니다.
- 당발: `FEP.OUTBOUND.REQ.Q`, `FEP.OUTBOUND.RES.Q`
- 타발: `FEP.INBOUND.REQ.Q`, `FEP.INBOUND.RES.Q`

### 2. 환경변수 설정 및 기동
```bash
cp .env.example .env
# .env 파일에서 FEP_ARTEMIS_BROKER_URL, FEP_ARTEMIS_USER, FEP_ARTEMIS_PASSWORD 수정

docker compose up -d --build
```

기동 후 포트 구성:
- `modern-fep`: HTTP `8080`, 타발 TCP Server `9100`
- `mock-institution`: 제어 HTTP API `8090`, Mock 대외기관 TCP Server `9000`

### 3. 동작 확인 및 시뮬레이션 테스트

홈서버에서 아래 통합 시나리오 스크립트로 당발·타발·지연·무응답·강제 단절/재연결·동시성 테스트를 한 번에 실행할 수 있습니다 (`curl`만 필요):

```bash
chmod +x ./scripts/test-homeserver.sh

./scripts/test-homeserver.sh                              # 전체 10개 시나리오 실행 (http://localhost:8090)
./scripts/test-homeserver.sh all http://oksusu-swamp:8090 # Tailscale 호스트 대상 실행
./scripts/test-homeserver.sh outbound                     # 당발 정상 거래만 실행
./scripts/test-homeserver.sh outbound-disconnect          # 강제 단절 후 자동 재연결 검증
./scripts/test-homeserver.sh inbound                      # 타발 정상 승인만 실행
./scripts/test-homeserver.sh concurrent                   # 당발 10건 + 타발 10건 동시 멀티플렉싱 테스트
```

개별 `curl` 명령어로 직접 확인하려면 아래와 같이 호출합니다:

1. **연결 상태 및 송수신 통계 확인**
   ```bash
   curl http://localhost:8090/api/status
   ```
2. **당발(Outbound) 테스트 (`Mock 내부 승인계 → Artemis → modern-fep → Mock 대외기관:9000 → 응답`)**
   - `curl` 한 번으로 당발 전체 왕복을 즉시 실행하거나, Artemis 웹 콘솔(`:8161/console`)에서 직접 발행할 수 있습니다:
   ```bash
   # 정상 당발 거래
   curl -X POST http://localhost:8090/api/core/outbound/send \
     -H "Content-Type: application/json" \
     -d '{"body": "TRANSFER:50000"}'

   # 대외기관 지연 / 무응답 / 강제 단절 시뮬레이션
   curl -X POST http://localhost:8090/api/core/outbound/send \
     -H "Content-Type: application/json" \
     -d '{"body": "DELAY:500:AUTH"}'
   ```
   - 전문 본문(앞 12바이트 거래고유번호 이후) 키워드로 대외기관 장애 시뮬레이션이 가능합니다:

   | 전문 예시 | Mock 대외기관 동작 |
   | --- | --- |
   | `TX0000000001TRANSFER` | 즉시 `TX0000000001RES:TRANSFER` 응답 |
   | `TX0000000002DELAY:500:AUTH` | `500ms` 비동기 지연 후 `TX0000000002RES:AUTH` 응답 |
   | `TX0000000003DROP` | 의도적 무응답 (타임아웃 테스트) |
   | `TX0000000004DISCONNECT` | 즉시 TCP 소켓 강제 절단 (Fail-Fast · 자동 재연결 테스트) |

3. **런타임 지연 / Heartbeat 토글 및 강제 단절**
   ```bash
   # 모든 당발 응답에 300ms 지연 부여 (또는 respondToHeartbeat=false로 좀비 연결 시뮬레이션)
   curl -X POST http://localhost:8090/api/server/config \
     -H "Content-Type: application/json" \
     -d '{"defaultDelayMs": 300, "respondToHeartbeat": true}'

   # 접속 중인 모든 FEP TCP 소켓 강제 종료 (자동 재연결 확인)
   curl -X POST http://localhost:8090/api/server/disconnect-all
   ```

4. **타발(Inbound) 테스트 (`Mock VAN → modern-fep:9100 → Artemis → Mock 내부 승인계 → 응답`)**
   - `compose.yaml`에서 `MOCK_CORE_ENABLED=true`로 Mock 내부 승인계가 자동 실행되므로, `curl` 한 번으로 타발 왕복 전체를 즉시 검증할 수 있습니다:
   ```bash
   # 정상 승인 (APPROVED:AUTH:10000)
   curl -X POST http://localhost:8090/api/van/send \
     -H "Content-Type: application/json" \
     -d '{"body": "AUTH:10000"}'

   # 내부 승인계 지연 / 거절 / 무응답 시뮬레이션
   curl -X POST http://localhost:8090/api/van/send \
     -H "Content-Type: application/json" \
     -d '{"body": "DELAY:500:AUTH:20000"}'

   curl -X POST http://localhost:8090/api/van/send \
     -H "Content-Type: application/json" \
     -d '{"body": "DECLINE:LIMIT"}'

   # 런타임 내부 승인계 기본 지연 변경
   curl -X POST http://localhost:8090/api/core/config \
     -H "Content-Type: application/json" \
     -d '{"defaultDelayMs": 200}'
   ```

---

## Prometheus / Grafana 모니터링

`modern-fep`은 Spring Boot Actuator + Micrometer Prometheus를 내장하고 있어 별도 에이전트 없이 `/actuator/prometheus`와 `/actuator/health`를 바로 스크래핑할 수 있습니다.

- **메트릭 엔드포인트**: `http://<host>:8080/actuator/prometheus`
- **헬스체크 (회선 상태 포함)**: `http://<host>:8080/actuator/health`

### 주요 커스텀 FEP 메트릭

| 메트릭명 (Prometheus) | 타입 | 설명 |
| --- | --- | --- |
| `fep_tcp_client_connected` | Gauge | 당발 대외기관 소켓 연결 상태 (`1`=연결, `0`=단절) |
| `fep_tcp_client_pending_requests` | Gauge | 당발 응답 대기 중인 인플라이트 요청 수 |
| `fep_tcp_client_requests_total` | Counter | 당발 TCP 요청 수 (`mode`, `outcome` 태그별 TPS/오류율) |
| `fep_tcp_client_request_duration_seconds_bucket` | Histogram | 당발 대외기관 TCP 왕복 지연시간 (P50/P95/P99) |
| `fep_tcp_client_reconnects_total` | Counter | 당발 자동 재연결 시도 누적 횟수 |
| `fep_tcp_client_heartbeats_total` | Counter | 당발 Heartbeat(`sent`/`received`) 횟수 |
| `fep_tcp_server_running` | Gauge | 타발 TCP Server 기동 상태 (`1`/`0`) |
| `fep_tcp_server_active_connections` | Gauge | 현재 접속 중인 VAN/대외기관 상시 소켓 수 |
| `fep_tcp_server_frames_total` | Counter | 타발 프레임 송수신 수 (`direction=inbound\|outbound`) |
| `fep_tcp_server_idle_evictions_total` | Counter | Reader Idle 초과 좀비 클라이언트 절단 횟수 |
| `fep_eai_outbound_messages_total` / `_duration_seconds` | Counter / Histogram | EAI 당발 브리지 처리량 및 지연시간 |
| `fep_eai_inbound_messages_total` / `_duration_seconds` | Counter / Histogram | EAI 타발 브리지 처리량 및 지연시간 |

### Prometheus `scrape_configs` 설정 예시

```yaml
- job_name: "modern-fep"
  metrics_path: "/actuator/prometheus"
  scrape_interval: 10s
  static_configs:
    - targets: ["host.docker.internal:8080"] # 또는 ["oksusu-swamp:8080"]
```

### Grafana 대시보드 Import
- [monitoring/grafana/modern-fep-dashboard.json](monitoring/grafana/modern-fep-dashboard.json) 파일을 Grafana UI(**Dashboards → New → Import → Upload / Paste JSON**)로 바로 가져와 당발·타발 TPS, 회선 상태, 재연결, Heartbeat, 지연시간(P50/P95/P99), JVM 리소스를 실시간 모니터링할 수 있습니다.

---

## 주요 설정 파일

- [src/main/resources/application.properties](src/main/resources/application.properties): 기본 프로파일 (Embedded Artemis + 외부 TCP/JMS 안전 기본값 `enabled=false`)
- [src/main/resources/application-homeserver.properties](src/main/resources/application-homeserver.properties): 홈서버 프로파일 (`spring.artemis.mode=native`, 당발·타발 활성화)
- [mock-institution/src/main/resources/application.properties](mock-institution/src/main/resources/application.properties): Mock 대외기관 서버 및 VAN 클라이언트 설정
- [AGENT.md](AGENT.md): 프로젝트 아키텍처 결정, 불변식 및 개발·검증 가이드
