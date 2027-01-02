# Step 5 — Cold 영역 구축 (SeaweedFS `weed mini` + Parquet/ZSTD + Apache Iceberg + DuckDB)

Spark·Flink·Trino 같은 무거운 JVM 분산 엔진 없이, **SeaweedFS(`weed mini` 올인원 S3 + Iceberg REST Catalog)** 와 **경량 Python `PyIceberg` 마이크로배치 적재기(`cold-loader`)** 로 Kafka `fep-tx-raw`를 ClickHouse와 독립 병렬 소비해 장기 저비용 Cold 스토리지(ZSTD Parquet + Iceberg)에 적재합니다.

- **SeaweedFS (`weed mini`)**: `cpus: "0.5"`, `memory: 512m` — S3 API(`8333`) + Iceberg REST Catalog(`8181`) 단일 바이너리
- **`fep-cold-loader`**: `cpus: "0.5"`, `memory: 384m` — Kafka `iceberg_fep_tx_cold_v1` 독립 컨슈머 그룹, 소파일(Small File) 방지 마이크로배치(500건 또는 30초마다 1개 ZSTD Parquet 커밋), `raw_payload` 순수 `Binary` 보존
- **DuckDB 온디맨드 조회**: 별도 호스트 설치 없이 `fep-cold-loader` 컨테이너 내 `/app/query_cold.py`로 즉시 실행

---

## 홈서버 공통 `compose.yaml` 추가 블록

### 1. `services:` 하단에 `seaweedfs` + `cold-loader` 추가

```yaml
  seaweedfs:
    image: chrislusf/seaweedfs:latest
    container_name: seaweedfs
    command: "mini -dir=/data -s3.port=8333 -s3.port.iceberg=8181"
    ports:
      - "8333:8333" # S3 호환 Object Storage API
      - "8181:8181" # Apache Iceberg REST Catalog API
      - "8888:8888" # Filer Web UI (선택)
    environment:
      AWS_ACCESS_KEY_ID: fep_admin
      AWS_SECRET_ACCESS_KEY: fep_admin
      S3_TABLE_BUCKET: warehouse
    volumes:
      - seaweedfs_data:/data
    deploy:
      resources:
        limits:
          cpus: "0.5"
          memory: 512m
    restart: unless-stopped

  cold-loader:
    build:
      context: https://github.com/yung5060/modern-fep.git#main
      dockerfile: cold-loader/Dockerfile
    container_name: fep-cold-loader
    depends_on:
      - kafka
      - seaweedfs
    environment:
      KAFKA_BOOTSTRAP_SERVERS: "kafka:29092"
      KAFKA_TOPIC: "fep-tx-raw"
      KAFKA_GROUP_ID: "iceberg_fep_tx_cold_v1"
      S3_ENDPOINT: "http://seaweedfs:8333"
      S3_ACCESS_KEY: "fep_admin"
      S3_SECRET_KEY: "fep_admin"
      S3_REGION: "us-east-1"
      ICEBERG_WAREHOUSE_BUCKET: "warehouse"
      ICEBERG_REST_URI: "http://seaweedfs:8181"
      ICEBERG_AUTH_MODE: "sigv4"
      ICEBERG_SIGNING_NAME: "s3tables"
      ICEBERG_NAMESPACE: "fep_cold"
      ICEBERG_TABLE: "tx_log_cold"
      # 소파일 방지 및 대용량 전문 메모리 보호 마이크로배치 기준 (500건 또는 32MB 또는 30초마다 ZSTD Parquet 1파일 커밋)
      BATCH_MAX_ROWS: "500"
      BATCH_MAX_BYTES: "33554432"
      BATCH_MAX_SECONDS: "30"
    deploy:
      resources:
        limits:
          cpus: "0.5"
          memory: 384m
    restart: unless-stopped

  cold-ui:
    build:
      context: https://github.com/yung5060/modern-fep.git#main
      dockerfile: cold-loader/Dockerfile
    container_name: fep-cold-ui
    depends_on:
      - seaweedfs
    ports:
      - "8092:8092" # 독립 Cold 장기 거래 로그 웹 검색 UI (http://oksusu-swamp:8092)
    command: ["uvicorn", "web_ui:app", "--host", "0.0.0.0", "--port", "8092"]
    environment:
      S3_ENDPOINT: "http://seaweedfs:8333"
      S3_ACCESS_KEY: "fep_admin"
      S3_SECRET_KEY: "fep_admin"
      S3_REGION: "us-east-1"
      ICEBERG_WAREHOUSE_BUCKET: "warehouse"
      ICEBERG_REST_URI: "http://seaweedfs:8181"
      ICEBERG_AUTH_MODE: "sigv4"
      ICEBERG_SIGNING_NAME: "s3tables"
      ICEBERG_NAMESPACE: "fep_cold"
      ICEBERG_TABLE: "tx_log_cold"
      DUCKDB_MEMORY_LIMIT: "200MB"
    deploy:
      resources:
        limits:
          cpus: "0.5"
          memory: 384m
    restart: unless-stopped
```

### 2. `volumes:` 하단에 볼륨 추가

```yaml
volumes:
  seaweedfs_data:
```

---

## 기동 및 DuckDB 온디맨드 조회 검증

```bash
# 1. SeaweedFS + Cold 적재기 빌드 및 기동
docker compose build --no-cache cold-loader
docker compose up -d seaweedfs cold-loader

# 2. 약 35초 후 첫 마이크로배치 커밋 로그 확인
docker logs --tail 30 fep-cold-loader

# 3. DuckDB 온디맨드 조회 (전체 최신 15건 + Parquet 파일 목록 + EUC-KR 한글 디코딩)
docker exec fep-cold-loader python /app/query_cold.py

# 4. 조건 필터 조회 예시 (거절 9001만 / 특정 GUID만)
docker exec fep-cold-loader python /app/query_cold.py --interface-id CARD_AUT --response-code 9001
docker exec fep-cold-loader python /app/query_cold.py --guid VNF5T0000041
```
