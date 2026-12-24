-- ============================================================================
-- Adaptif Trafik Sinyal Kontrol Sistemi - ClickHouse Şeması (Faz 6)
-- Hedef sürüm: clickhouse/clickhouse-server:24.8
-- Kaynak sözleşme: plan/SOZLESME.md
--
-- NOTLAR (Başlatma & Topic Hazırlığı):
-- 1. Bu dosya docker-compose içinde /docker-entrypoint-initdb.d/init.sql olarak
--    mount edilir. ClickHouse yalnızca veri hacmi (/var/lib/clickhouse) boşken
--    entrypoint scriptlerini çalıştırır.
-- 2. Kafka engine tabloları oluşturulurken broker veya topic henüz hazır değilse
--    ClickHouse servisi çökmez; tüketici arka planda yeniden dener (loglarda
--    "Unknown topic or partition" uyarısı görülebilir). Yine de temiz başlangıç
--    için docker-compose.yml'de clickhouse servisinin kafka-init tamamlandıktan
--    sonra başlaması (depends_on: kafka-init: condition: service_completed_successfully)
--    önerilir.
-- 3. ClickHouse 24.8 varsayılan olarak JSONEachRow formatında bilinmeyen alanları
--    yok sayar (input_format_skip_unknown_fields = 1).
-- 4. kafka_skip_broken_messages = 100 ile bozuk JSON satırlarının tüketiciyi
--    kilitlemesi önlenir.
-- ============================================================================

CREATE DATABASE IF NOT EXISTS traffic;

-- ============================================================================
-- 1) traffic.raw (sumo-bridge -> Kafka 'traffic.raw' -> ClickHouse)
-- Mesaj şeması:
-- {run_id, tls_id, lane_id, approach, sim_time, event_time, ts_wall,
--  halting, speed, occupancy, waiting, veh}
-- ============================================================================

CREATE TABLE IF NOT EXISTS traffic.raw
(
    run_id     String,
    tls_id     String,
    lane_id    String,
    approach   String,
    sim_time   Float32,
    event_time DateTime64(3),
    ts_wall    Float64,
    ts_wall_dt DateTime64(3),
    halting    UInt16,
    speed      Float32,
    occupancy  Float32,
    waiting    Float32,
    veh        UInt16
)
ENGINE = MergeTree
ORDER BY (run_id, tls_id, event_time, lane_id);

CREATE TABLE IF NOT EXISTS traffic.raw_kafka
(
    run_id     String,
    tls_id     String,
    lane_id    String,
    approach   String,
    sim_time   Float32,
    event_time Float64,
    ts_wall    Float64,
    halting    Float32,
    speed      Float32,
    occupancy  Float32,
    waiting    Float32,
    veh        Float32
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'traffic.raw',
    kafka_group_name = 'ch_raw_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.raw_mv
TO traffic.raw
AS
SELECT
    run_id,
    tls_id,
    lane_id,
    approach,
    sim_time,
    fromUnixTimestamp64Milli(toInt64(round(event_time * 1000))) AS event_time,
    ts_wall,
    fromUnixTimestamp64Milli(toInt64(round(ts_wall * 1000))) AS ts_wall_dt,
    toUInt16(greatest(0, round(halting))) AS halting,
    speed,
    occupancy,
    waiting,
    toUInt16(greatest(0, round(veh))) AS veh
FROM traffic.raw_kafka;

-- ============================================================================
-- 2) traffic.metrics (Spark Streaming -> Kafka 'traffic.metrics' -> ClickHouse)
-- Mesaj şeması:
-- {run_id, tls_id, approach, window_start, window_end, sim_time_end,
--  queue_avg, queue_max, wait_avg, speed_avg, occ_avg, veh_avg,
--  n_records, last_ts_wall, emitted_at}
--
-- Not: window_start ve window_end koordinatör kararı uyarınca epoch milisaniye
-- (Int64) olarak gelir ve MV içinde fromUnixTimestamp64Milli ile DateTime64(3)'e
-- dönüştürülür. Diğer zaman alanları (last_ts_wall, emitted_at) epoch sn Float64'tür.
-- ============================================================================

CREATE TABLE IF NOT EXISTS traffic.metrics
(
    run_id        String,
    tls_id        String,
    approach      String,
    window_start  DateTime64(3),
    window_end    DateTime64(3),
    sim_time_end  Float32,
    queue_avg     Float32,
    queue_max     UInt16,
    wait_avg      Float32,
    speed_avg     Float32,
    occ_avg       Float32,
    veh_avg       Float32,
    n_records     UInt32,
    last_ts_wall  Float64,
    emitted_at    Float64,
    emitted_at_dt DateTime64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, tls_id, window_start, approach);

CREATE TABLE IF NOT EXISTS traffic.metrics_kafka
(
    run_id       String,
    tls_id       String,
    approach     String,
    window_start Int64,
    window_end   Int64,
    sim_time_end Float32,
    queue_avg    Float32,
    queue_max    Float32,
    wait_avg     Float32,
    speed_avg    Float32,
    occ_avg      Float32,
    veh_avg      Float32,
    n_records    UInt32,
    last_ts_wall Float64,
    emitted_at   Float64
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'traffic.metrics',
    kafka_group_name = 'ch_metrics_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.metrics_mv
TO traffic.metrics
AS
SELECT
    run_id,
    tls_id,
    approach,
    fromUnixTimestamp64Milli(window_start) AS window_start,
    fromUnixTimestamp64Milli(window_end) AS window_end,
    sim_time_end,
    queue_avg,
    toUInt16(greatest(0, round(queue_max))) AS queue_max,
    wait_avg,
    speed_avg,
    occ_avg,
    veh_avg,
    n_records,
    last_ts_wall,
    emitted_at,
    fromUnixTimestamp64Milli(toInt64(round(emitted_at * 1000))) AS emitted_at_dt
FROM traffic.metrics_kafka;

-- ============================================================================
-- 3) traffic.decisions (Kafka 'traffic.events' -> ClickHouse)
-- Hem adaptive moddaki uygulanan (applied=true) onay kayıtlarını hem de
-- fixed moddaki uygulanmayan (applied=false) karar kayıtlarını tutar.
-- Mesaj şeması:
-- {run_id, tls_id, old_program, new_program, reason, window_last_ts,
--  emitted_at, decided_at, applied_at, sim_time, mode, applied}
-- ============================================================================

CREATE TABLE IF NOT EXISTS traffic.decisions
(
    run_id             String,
    tls_id             String,
    old_program        String,
    new_program        String,
    reason             String,
    window_last_ts     Float64,
    emitted_at         Float64,
    decided_at         Float64,
    applied_at         Float64,
    decided_at_dt      DateTime64(3),
    applied_at_dt      DateTime64(3),
    sim_time           Float32,
    mode               LowCardinality(String),
    applied            Bool,
    spark_latency_s    Float64,
    decision_latency_s Float64,
    apply_latency_s    Float64,
    e2e_latency_s      Float64
)
ENGINE = MergeTree
ORDER BY (run_id, decided_at);

CREATE TABLE IF NOT EXISTS traffic.decisions_kafka
(
    run_id         String,
    tls_id         String,
    old_program    String,
    new_program    String,
    reason         String,
    window_last_ts Float64,
    emitted_at     Float64,
    decided_at     Float64,
    applied_at     Nullable(Float64),
    sim_time       Float32,
    mode           String,
    applied        Bool
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'traffic.events',
    kafka_group_name = 'ch_decisions_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.decisions_mv
TO traffic.decisions
AS
SELECT
    run_id,
    tls_id,
    old_program,
    new_program,
    reason,
    window_last_ts,
    emitted_at,
    decided_at,
    coalesce(applied_at, 0.0) AS applied_at,
    fromUnixTimestamp64Milli(toInt64(round(decided_at * 1000))) AS decided_at_dt,
    if(
        applied AND coalesce(applied_at, 0.0) > 0,
        fromUnixTimestamp64Milli(toInt64(round(coalesce(applied_at, 0.0) * 1000))),
        toDateTime64(0, 3)
    ) AS applied_at_dt,
    sim_time,
    mode,
    applied,
    if(emitted_at > 0 AND window_last_ts > 0, emitted_at - window_last_ts, 0.0) AS spark_latency_s,
    if(decided_at > 0 AND emitted_at > 0, decided_at - emitted_at, 0.0) AS decision_latency_s,
    if(applied AND coalesce(applied_at, 0.0) > 0 AND decided_at > 0, coalesce(applied_at, 0.0) - decided_at, 0.0) AS apply_latency_s,
    if(applied AND coalesce(applied_at, 0.0) > 0 AND window_last_ts > 0, coalesce(applied_at, 0.0) - window_last_ts, 0.0) AS e2e_latency_s
FROM traffic.decisions_kafka;
