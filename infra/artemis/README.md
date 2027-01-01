# Step 2 — ActiveMQ Artemis 로그 큐 무영향 복제(Divert) 적용 가이드

TIBCO EMS의 `Bridge` 패턴을 Apache ActiveMQ Artemis의 **Non-Exclusive `Divert`** + **`addressFullMessagePolicy=DROP`**으로 재현합니다.

```text
Custom FEP ──(BytesMessage, TTL 10m)──▶ FEP.TX.LOG.ORIG.Q (원본 큐)
                                             │
                                  [Non-Exclusive Divert]
                                             ▼
                                       FEP.TX.LOG.MIRROR.Q (복제 큐, 50MB/5만건 상한, 초과 시 DROP)
                                             │
                                             ▼ (Step 3)
                                        :log-bridge ──▶ Kafka (fep-tx-raw)
```

---

## 홈서버 기존 `compose.yaml` 적용 방법 (볼륨 초기화 불필요)

홈서버에 이미 `artemis_data` 볼륨이 생성되어 있으므로 `EXTRA_ARGS`는 재실행되지 않습니다.
대신 기존 `prometheus`/`grafana`와 동일한 Docker Compose `configs:` 방식으로
`fep-txlog-divert.properties`를 마운트하고 `command`에 `--properties`만 넘기면 **기존 볼륨을 유지한 채 즉시 적용**됩니다.

### 1. 홈서버 공통 `compose.yaml`의 `artemis` 서비스 수정

```yaml
  artemis:
    image: apache/activemq-artemis:latest
    container_name: activemq-artemis
    ports:
      - "61616:61616"
      - "8161:8161"
    command:
      - "run"
      - "--properties"
      - "/opt/artemis-config/fep-txlog-divert.properties"
    environment:
      ARTEMIS_USER: fep_admin
      ARTEMIS_PASSWORD: fep_admin
      EXTRA_ARGS: "--http-host 0.0.0.0 --relax-jolokia --queues FEP.OUTBOUND.REQ.Q,FEP.OUTBOUND.RES.Q,FEP.INBOUND.REQ.Q,FEP.INBOUND.RES.Q,FEP.TX.LOG.ORIG.Q,FEP.TX.LOG.MIRROR.Q"
    configs:
      - source: artemis_txlog_divert_conf
        target: /opt/artemis-config/fep-txlog-divert.properties
    deploy:
      resources:
        limits:
          cpus: "0.75"
          memory: 1g
    volumes:
      - artemis_data:/var/lib/artemis-instance
    restart: unless-stopped
```

### 2. 같은 `compose.yaml` 하단 `configs:` 블록에 추가

```yaml
configs:
  artemis_txlog_divert_conf:
    content: |
      addressConfigurations."FEP.OUTBOUND.REQ.Q".routingTypes=ANYCAST
      addressConfigurations."FEP.OUTBOUND.REQ.Q".queueConfigs."FEP.OUTBOUND.REQ.Q".address=FEP.OUTBOUND.REQ.Q
      addressConfigurations."FEP.OUTBOUND.REQ.Q".queueConfigs."FEP.OUTBOUND.REQ.Q".routingType=ANYCAST

      addressConfigurations."FEP.OUTBOUND.RES.Q".routingTypes=ANYCAST
      addressConfigurations."FEP.OUTBOUND.RES.Q".queueConfigs."FEP.OUTBOUND.RES.Q".address=FEP.OUTBOUND.RES.Q
      addressConfigurations."FEP.OUTBOUND.RES.Q".queueConfigs."FEP.OUTBOUND.RES.Q".routingType=ANYCAST

      addressConfigurations."FEP.INBOUND.REQ.Q".routingTypes=ANYCAST
      addressConfigurations."FEP.INBOUND.REQ.Q".queueConfigs."FEP.INBOUND.REQ.Q".address=FEP.INBOUND.REQ.Q
      addressConfigurations."FEP.INBOUND.REQ.Q".queueConfigs."FEP.INBOUND.REQ.Q".routingType=ANYCAST

      addressConfigurations."FEP.INBOUND.RES.Q".routingTypes=ANYCAST
      addressConfigurations."FEP.INBOUND.RES.Q".queueConfigs."FEP.INBOUND.RES.Q".address=FEP.INBOUND.RES.Q
      addressConfigurations."FEP.INBOUND.RES.Q".queueConfigs."FEP.INBOUND.RES.Q".routingType=ANYCAST

      addressConfigurations."FEP.TX.LOG.ORIG.Q".routingTypes=ANYCAST
      addressConfigurations."FEP.TX.LOG.ORIG.Q".queueConfigs."FEP.TX.LOG.ORIG.Q".address=FEP.TX.LOG.ORIG.Q
      addressConfigurations."FEP.TX.LOG.ORIG.Q".queueConfigs."FEP.TX.LOG.ORIG.Q".routingType=ANYCAST

      addressConfigurations."FEP.TX.LOG.MIRROR.Q".routingTypes=ANYCAST
      addressConfigurations."FEP.TX.LOG.MIRROR.Q".queueConfigs."FEP.TX.LOG.MIRROR.Q".address=FEP.TX.LOG.MIRROR.Q
      addressConfigurations."FEP.TX.LOG.MIRROR.Q".queueConfigs."FEP.TX.LOG.MIRROR.Q".routingType=ANYCAST

      divertConfigurations.fep-tx-log-mirror-divert.routingName=fep-tx-log-mirror-divert
      divertConfigurations.fep-tx-log-mirror-divert.address=FEP.TX.LOG.ORIG.Q
      divertConfigurations.fep-tx-log-mirror-divert.forwardingAddress=FEP.TX.LOG.MIRROR.Q
      divertConfigurations.fep-tx-log-mirror-divert.exclusive=false

      addressSettings."FEP.TX.LOG.MIRROR.Q".addressFullMessagePolicy=DROP
      addressSettings."FEP.TX.LOG.MIRROR.Q".maxSizeBytes=52428800
      addressSettings."FEP.TX.LOG.MIRROR.Q".maxSizeMessages=50000
      addressSettings."FEP.TX.LOG.MIRROR.Q".expiryAddress=
      addressSettings."FEP.TX.LOG.MIRROR.Q".deadLetterAddress=

      addressSettings."FEP.TX.LOG.ORIG.Q".addressFullMessagePolicy=DROP
      addressSettings."FEP.TX.LOG.ORIG.Q".maxSizeBytes=52428800
      addressSettings."FEP.TX.LOG.ORIG.Q".maxSizeMessages=50000
      addressSettings."FEP.TX.LOG.ORIG.Q".expiryAddress=
      addressSettings."FEP.TX.LOG.ORIG.Q".deadLetterAddress=

      addressSettings."FEP.OUTBOUND.#".expiryAddress=
      addressSettings."FEP.INBOUND.#".expiryAddress=
```

*(미사용 `postgres`, `redis` 서비스는 각 서비스 블록에 `profiles: ["disabled"]`를 추가하면 정의를 유지한 채 기동되지 않아 4.5GB RAM을 확보할 수 있습니다.)*

---

## 적용 및 확인 절차

```bash
# 1. Artemis 컨테이너만 무중단 재생성
docker compose up -d artemis

# 2. 기동 로그에서 properties 적용 오류 여부 확인
docker logs --tail 50 activemq-artemis

# 3. 테스트 거래 1건 발송 (modern-fep 디렉터리에서)
./test-homeserver.sh outbound-fixed
```

4. Artemis 웹 콘솔(`http://oksusu-swamp:8161/console`) 확인:
   - `FEP.TX.LOG.ORIG.Q` 하위에 `Diverts` → `fep-tx-log-mirror-divert` 표시 확인
   - `Queues`에서 **`FEP.TX.LOG.ORIG.Q`와 `FEP.TX.LOG.MIRROR.Q` 양쪽에 동일한 메시지 건수(2건: REQ + RES)**가 복제되었는지 확인
   - `ExpiryQueue`에 만료 메시지가 누적되지 않는지 확인
