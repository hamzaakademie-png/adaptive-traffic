-- =============================================================================
-- Faz 5 - Sistem Metrikleri SQL Sorgulari (ClickHouse 24.8)
-- Tablolar: traffic.raw, traffic.metrics, traffic.decisions
--
-- Not: traffic.decisions tablosunun SOZLESME.md'deki traffic.events semasini
-- tam yansittigi varsayilir (ek sutunlar: emitted_at Float64, mode String,
-- applied UInt8/Bool). Bkz. NOTLAR.md (Varsayimlar ve Acik Sorular).
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 1. Uctan Uca Gecikme ve Ara Adimlar (Ortalama, Medyan, p95) - run_id & mode
--    t0 = window_last_ts, t1 = emitted_at, t2 = decided_at, t3 = applied_at
--    spark    = t1 - t0
--    decision = t2 - t1
--    apply    = t3 - t2 (yalnizca applied = 1 olan adaptive kararlar)
--    e2e      = t3 - t0 (yalnizca applied = 1 olan adaptive kararlar)
-- -----------------------------------------------------------------------------
SELECT
    run_id,
    mode,
    count()                                                                        AS total_decisions,
    countIf(applied = 1 AND applied_at > 0)                                        AS applied_decisions,

    -- Spark adimi (t1 - t0) [saniye]
    round(avg(emitted_at - window_last_ts), 4)                                     AS spark_avg_s,
    round(quantileExact(0.50)(emitted_at - window_last_ts), 4)                     AS spark_p50_s,
    round(quantileExact(0.95)(emitted_at - window_last_ts), 4)                     AS spark_p95_s,

    -- Karar adimi (t2 - t1) [saniye]
    round(avg(decided_at - emitted_at), 4)                                         AS decision_avg_s,
    round(quantileExact(0.50)(decided_at - emitted_at), 4)                         AS decision_p50_s,
    round(quantileExact(0.95)(decided_at - emitted_at), 4)                         AS decision_p95_s,

    -- Uygulama adimi (t3 - t2) [saniye]
    round(avgIf(applied_at - decided_at, applied = 1 AND applied_at > 0), 4)       AS apply_avg_s,
    round(quantileExactIf(0.50)(applied_at - decided_at, applied = 1 AND applied_at > 0), 4) AS apply_p50_s,
    round(quantileExactIf(0.95)(applied_at - decided_at, applied = 1 AND applied_at > 0), 4) AS apply_p95_s,

    -- Uctan uca gecikme (t3 - t0) [saniye]
    round(avgIf(applied_at - window_last_ts, applied = 1 AND applied_at > 0), 4)   AS e2e_avg_s,
    round(quantileExactIf(0.50)(applied_at - window_last_ts, applied = 1 AND applied_at > 0), 4) AS e2e_p50_s,
    round(quantileExactIf(0.95)(applied_at - window_last_ts, applied = 1 AND applied_at > 0), 4) AS e2e_p95_s,
    round(minIf(applied_at - window_last_ts, applied = 1 AND applied_at > 0), 4)   AS e2e_min_s,
    round(maxIf(applied_at - window_last_ts, applied = 1 AND applied_at > 0), 4)   AS e2e_max_s
FROM traffic.decisions
WHERE window_last_ts > 0
  AND emitted_at > 0
  AND decided_at > 0
GROUP BY run_id, mode
ORDER BY run_id, mode;


-- -----------------------------------------------------------------------------
-- 2. Kavsak Bazli Gecikme Kirilimi (run_id x tls_id)
-- -----------------------------------------------------------------------------
SELECT
    run_id,
    tls_id,
    count()                                                                        AS n_decisions,
    round(avg(emitted_at - window_last_ts), 4)                                     AS spark_avg_s,
    round(avg(decided_at - emitted_at), 4)                                         AS decision_avg_s,
    round(avgIf(applied_at - decided_at, applied = 1 AND applied_at > 0), 4)       AS apply_avg_s,
    round(avgIf(applied_at - window_last_ts, applied = 1 AND applied_at > 0), 4)   AS e2e_avg_s,
    round(quantileExactIf(0.50)(applied_at - window_last_ts, applied = 1 AND applied_at > 0), 4) AS e2e_p50_s,
    round(quantileExactIf(0.95)(applied_at - window_last_ts, applied = 1 AND applied_at > 0), 4) AS e2e_p95_s
FROM traffic.decisions
WHERE window_last_ts > 0 AND emitted_at > 0 AND decided_at > 0
GROUP BY run_id, tls_id
ORDER BY run_id, tls_id;


-- -----------------------------------------------------------------------------
-- 3. Gecikme Zaman Serisi (Grafana "Uctan Uca Gecikme" paneli icin)
-- -----------------------------------------------------------------------------
SELECT
    fromUnixTimestamp64Milli(toInt64(decided_at * 1000))                           AS ts,
    run_id,
    tls_id,
    old_program,
    new_program,
    round(emitted_at - window_last_ts, 4)                                          AS spark_s,
    round(decided_at - emitted_at, 4)                                              AS decision_s,
    if(applied = 1 AND applied_at > 0, round(applied_at - decided_at, 4), NULL)    AS apply_s,
    if(applied = 1 AND applied_at > 0, round(applied_at - window_last_ts, 4), NULL) AS e2e_s
FROM traffic.decisions
WHERE window_last_ts > 0
ORDER BY ts ASC;


-- -----------------------------------------------------------------------------
-- 4. Kayit / Saniye (Sistem Sagligi) - Zaman Serisi (traffic.raw)
-- -----------------------------------------------------------------------------
SELECT
    run_id,
    toStartOfSecond(fromUnixTimestamp64Milli(toInt64(ts_wall * 1000)))             AS wall_sec,
    count()                                                                        AS records_per_sec
FROM traffic.raw
GROUP BY run_id, wall_sec
ORDER BY run_id, wall_sec;


-- -----------------------------------------------------------------------------
-- 5. Kayit / Saniye Dagilimi (Ortalama, Medyan, p95, Min, Maks) - run_id bazli
-- -----------------------------------------------------------------------------
WITH per_sec AS (
    SELECT
        run_id,
        toStartOfSecond(fromUnixTimestamp64Milli(toInt64(ts_wall * 1000)))         AS wall_sec,
        count()                                                                    AS rps
    FROM traffic.raw
    GROUP BY run_id, wall_sec
)
SELECT
    run_id,
    count()                                                                        AS active_wall_secs,
    sum(rps)                                                                       AS total_records,
    round(avg(rps), 2)                                                             AS rps_avg,
    round(quantileExact(0.50)(rps), 2)                                             AS rps_p50,
    round(quantileExact(0.95)(rps), 2)                                             AS rps_p95,
    min(rps)                                                                       AS rps_min,
    max(rps)                                                                       AS rps_max
FROM per_sec
GROUP BY run_id
ORDER BY run_id;


-- -----------------------------------------------------------------------------
-- 6. Akis Surekliligi: Beklenen vs Gelen Kayit Sayisi (traffic.raw)
--    Her sim-saniyede kontrol edilen her serit icin 1 kayit beklenir.
-- -----------------------------------------------------------------------------
SELECT
    run_id,
    uniqExact(lane_id)                                                             AS n_lanes,
    toUInt32(floor(min(sim_time)))                                                 AS sim_start_s,
    toUInt32(floor(max(sim_time)))                                                 AS sim_end_s,
    (toUInt32(floor(max(sim_time))) - toUInt32(floor(min(sim_time))) + 1)          AS expected_sim_secs,
    uniqExact(toUInt32(floor(sim_time)))                                           AS observed_sim_secs,
    expected_sim_secs - observed_sim_secs                                          AS missing_sim_secs,
    expected_sim_secs * n_lanes                                                    AS expected_records,
    count()                                                                        AS received_records,
    round(100.0 * received_records / nullIf(expected_records, 0), 2)               AS completeness_pct
FROM traffic.raw
GROUP BY run_id
ORDER BY run_id;


-- -----------------------------------------------------------------------------
-- 7. Akis Surekliligi: Bosluklu Gercek Zaman Saniyeleri (traffic.raw)
--    Ardisik ts_wall saniyeleri arasinda > 1 sn fark olan kesintileri tespit eder.
-- -----------------------------------------------------------------------------
WITH wall_secs AS (
    SELECT
        run_id,
        toUInt64(floor(ts_wall))                                                   AS sec_epoch,
        count()                                                                    AS rec_count
    FROM traffic.raw
    GROUP BY run_id, sec_epoch
),
with_gaps AS (
    SELECT
        run_id,
        sec_epoch,
        lagInFrame(sec_epoch, 1, sec_epoch) OVER (
            PARTITION BY run_id ORDER BY sec_epoch
        )                                                                          AS prev_sec_epoch,
        if(sec_epoch > prev_sec_epoch + 1, sec_epoch - prev_sec_epoch - 1, 0)      AS gap_secs
    FROM wall_secs
)
SELECT
    run_id,
    countIf(gap_secs > 0)                                                          AS gap_events,
    sum(gap_secs)                                                                  AS total_empty_wall_secs,
    max(gap_secs)                                                                  AS max_single_gap_secs
FROM with_gaps
GROUP BY run_id
ORDER BY run_id;


-- -----------------------------------------------------------------------------
-- 8. Akis Surekliligi: Spark Pencere Tamamlanma Orani (traffic.metrics)
--    10 sn tumbling pencere varsayimiyla beklenen vs uretilen pencere sayisi.
-- -----------------------------------------------------------------------------
SELECT
    run_id,
    tls_id,
    uniqExact(window_start)                                                        AS observed_windows,
    toUInt32(dateDiff('second', min(window_start), max(window_end)) / 10)          AS expected_windows_10s,
    round(100.0 * observed_windows / nullIf(expected_windows_10s, 0), 2)           AS window_completeness_pct,
    round(avg(n_records), 2)                                                       AS avg_records_per_approach_window
FROM traffic.metrics
GROUP BY run_id, tls_id
ORDER BY run_id, tls_id;


-- -----------------------------------------------------------------------------
-- 9. Karar Kararliligi (Anti-Flapping & MIN_HOLD_SEC Dogrulama)
-- -----------------------------------------------------------------------------
WITH ordered AS (
    SELECT
        run_id,
        tls_id,
        sim_time,
        old_program,
        new_program,
        lagInFrame(sim_time, 1, NULL) OVER (
            PARTITION BY run_id, tls_id ORDER BY sim_time, decided_at
        )                                                                          AS prev_sim_time
    FROM traffic.decisions
)
SELECT
    run_id,
    tls_id,
    count()                                                                        AS total_switches,
    round(min(sim_time - prev_sim_time), 2)                                        AS min_hold_observed_s,
    round(avg(sim_time - prev_sim_time), 2)                                        AS avg_hold_observed_s
FROM ordered
GROUP BY run_id, tls_id
ORDER BY run_id, tls_id;


-- =============================================================================
-- Not: Kafka Consumer Lag (ClickHouse disinda olculur)
-- Deney sirasinda Kafka konteynerinden asagidaki komutla orneklenebilir:
--   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
--     --bootstrap-server kafka:9092 --describe --group decision-service
-- =============================================================================
