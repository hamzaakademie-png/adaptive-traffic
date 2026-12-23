#!/usr/bin/env bash
# YazLab2 - Adaptif Trafik Sinyal Kontrol Sistemi
# Faz 7 Otomatik Deney Kosucusu (Linux / macOS / Git Bash)
# 3 senaryo x 2 yontem (fixed, adaptive) x 3 seed = 18 kosu

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

# Varsayilan deney matrisi (ortam degiskeni veya argumanla degistirilebilir)
SCENARIOS=(${SCENARIOS:-s0_normal s1_surge s2_closure})
MODES=(${MODES:-fixed adaptive})
# Varsayilan seedler 4, 5, 6: karar esikleri seed 1 ve 2 ile ayarlandigi icin
# ayni seedlerle olcmek sonucu iyimser gosterir (out-of-sample degerlendirme).
SEEDS=(${SEEDS:-4 5 6})
SIM_END="${SIM_END:-3600}"
SIM_SPEED="${SIM_SPEED:-5}"
SPARK_WAIT_SEC="${SPARK_WAIT_SEC:-45}"
PAUSE_SEC="${PAUSE_SEC:-5}"
RESULTS_DIR="${RESULTS_DIR:-results}"
LOG_FILE="${LOG_FILE:-${RESULTS_DIR}/run_all.log}"
FORCE="${FORCE:-0}"
DRY_RUN="${DRY_RUN:-0}"
FAIL_FAST="${FAIL_FAST:-0}"

usage() {
  cat <<'EOF'
Kullanim: ./experiments/run_all.sh [secenekler]

Secenekler:
  --force          tam cikti varsa bile yeniden calistir
  --dry-run        Docker komutunu calistirmadan planlanan kosulari yazdir
  --fail-fast      Ilk basarisiz kosuda dur
  --pause <sn>     Kosular arasi bekleme suresi (varsayilan: 5)
  -h, --help       Bu yardim metnini goster

Ortam degiskenleri ile filtreleme ornegi:
  SCENARIOS="s1_surge" MODES="fixed adaptive" SEEDS="4" ./experiments/run_all.sh
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --force)     FORCE=1; shift ;;
    --dry-run)   DRY_RUN=1; shift ;;
    --fail-fast) FAIL_FAST=1; shift ;;
    --pause)     PAUSE_SEC="$2"; shift 2 ;;
    -h|--help)   usage; exit 0 ;;
    *)           echo "Bilinmeyen parametre: $1" >&2; usage; exit 2 ;;
  esac
done

mkdir -p "${RESULTS_DIR}"

log() {
  local level="$1"
  shift
  local ts
  ts="$(date '+%Y-%m-%d %H:%M:%S')"
  printf '[%s] [%s] %s\n' "${ts}" "${level}" "$*" | tee -a "${LOG_FILE}"
}

is_run_complete() {
  local run_dir="$1"
  local tripinfo="${run_dir}/tripinfo.xml"
  local summary="${run_dir}/summary.xml"

  [[ -s "${tripinfo}" ]] || return 1
  tail -n 5 "${tripinfo}" 2>/dev/null | grep -q '</tripinfos>' || return 1

  if [[ -f "${summary}" ]]; then
    [[ -s "${summary}" ]] || return 1
    tail -n 5 "${summary}" 2>/dev/null | grep -q '</summary>' || return 1
  fi
  return 0
}

wait_spark_and_decision_ready() {
  local min_wait="${SPARK_WAIT_SEC}"
  local max_wait=120
  local start_ts
  start_ts="$(date +%s)"
  local spark_ready=0
  local dec_ready=0

  while true; do
    local now elapsed
    now="$(date +%s)"
    elapsed=$((now - start_ts))

    if [[ "${spark_ready}" -eq 0 ]] && docker logs traffic-spark 2>&1 | grep -q "Started streaming query"; then
      spark_ready=1
      log "INFO" "Spark streaming query hazir (${elapsed}s)."
    fi
    if [[ "${dec_ready}" -eq 0 ]] && docker logs traffic-decision 2>&1 | grep -Eq "Kafka partitions assigned|Decision service started"; then
      dec_ready=1
      log "INFO" "Decision servisi hazir (${elapsed}s)."
    fi

    if [[ "${spark_ready}" -eq 1 && "${dec_ready}" -eq 1 && "${elapsed}" -ge "${min_wait}" ]]; then
      break
    fi
    if [[ "${elapsed}" -ge "${max_wait}" ]]; then
      log "WARN" "Spark hazirlik mesaji ${max_wait}s icinde gorulmedi; devam ediliyor."
      break
    fi
    sleep 3
  done
}

if [[ "${DRY_RUN}" -eq 0 ]] && ! command -v docker >/dev/null 2>&1; then
  log "ERROR" "docker komutu bulunamadi. Docker Desktop / Engine kurulu ve PATH icinde olmali."
  exit 1
fi

TOTAL=$(( ${#SCENARIOS[@]} * ${#MODES[@]} * ${#SEEDS[@]} ))
IDX=0
COMPLETED=0
SKIPPED=0
FAILED=0
BATCH_START="$(date +%s)"

log "INFO" "============================================================"
log "INFO" "Faz 7 deney kosusu basliyor: toplam ${TOTAL} kosu"
log "INFO" "Senaryolar: ${SCENARIOS[*]} | Modlar: ${MODES[*]} | Seedler: ${SEEDS[*]}"
log "INFO" "SIM_END=${SIM_END} | SIM_SPEED=${SIM_SPEED} | SparkWait=${SPARK_WAIT_SEC}s | Pause=${PAUSE_SEC}s | Force=${FORCE} | DryRun=${DRY_RUN}"
log "INFO" "============================================================"

# Senaryo -> Seed -> Mod sirasi: her (senaryo, seed) icin fixed+adaptive cifti pes pese kosar
for sc in "${SCENARIOS[@]}"; do
  for seed in "${SEEDS[@]}"; do
    for mode in "${MODES[@]}"; do
      IDX=$((IDX + 1))
      RUN_ID="${sc}_${mode}_seed${seed}"
      RUN_DIR="${RESULTS_DIR}/${RUN_ID}"
      TRIPINFO="${RUN_DIR}/tripinfo.xml"

      # Tamamlanmis kosu kontrolu (yarim kalmis tripinfo.xml / summary.xml atlanmaz)
      if [[ "${FORCE}" -eq 0 ]] && is_run_complete "${RUN_DIR}"; then
        SKIPPED=$((SKIPPED + 1))
        log "SKIP" "(${IDX}/${TOTAL}) ${RUN_ID} -> tam cikti zaten mevcut, atlaniyor."
        continue
      elif [[ "${FORCE}" -eq 0 && -f "${TRIPINFO}" ]]; then
        log "WARN" "(${IDX}/${TOTAL}) ${RUN_ID} -> yarim kalmis tripinfo.xml/summary.xml tespit edildi, yeniden calistirilacak."
      fi

      mkdir -p "${RUN_DIR}"
      log "START" "(${IDX}/${TOTAL}) ${RUN_ID} (SCENARIO=${sc}, CONTROL_MODE=${mode}, SEED=${seed}, SIM_END=${SIM_END}, SIM_SPEED=${SIM_SPEED})"

      if [[ "${DRY_RUN}" -eq 1 ]]; then
        log "DRYRUN" "SCENARIO=${sc} CONTROL_MODE=${mode} SEED=${seed} RUN_ID=${RUN_ID} SIM_END=${SIM_END} SIM_SPEED=${SIM_SPEED} docker compose run --rm sumo-bridge"
        COMPLETED=$((COMPLETED + 1))
        continue
      fi

      RUN_START="$(date +%s)"
      # Spark (temiz checkpoint) ve karar servisini bu kosunun CONTROL_MODE ve RUN_ID degerleriyle yeniden baslat
      SCENARIO="${sc}" CONTROL_MODE="${mode}" SEED="${seed}" RUN_ID="${RUN_ID}" SIM_END="${SIM_END}" SIM_SPEED="${SIM_SPEED}" CLEAN_CHECKPOINT_ON_START=true \
        docker compose up -d --force-recreate --no-deps spark decision >> "${LOG_FILE}" 2>&1
      wait_spark_and_decision_ready
      SCENARIO="${sc}" CONTROL_MODE="${mode}" SEED="${seed}" RUN_ID="${RUN_ID}" SIM_END="${SIM_END}" SIM_SPEED="${SIM_SPEED}" \
        docker compose run --rm \
          -e "SCENARIO=${sc}" \
          -e "CONTROL_MODE=${mode}" \
          -e "SEED=${seed}" \
          -e "RUN_ID=${RUN_ID}" \
          -e "SIM_END=${SIM_END}" \
          -e "SIM_SPEED=${SIM_SPEED}" \
          sumo-bridge >> "${LOG_FILE}" 2>&1
      RC=$?
      RUN_END="$(date +%s)"
      ELAPSED=$((RUN_END - RUN_START))

      if [[ "${RC}" -eq 0 ]] && is_run_complete "${RUN_DIR}"; then
        COMPLETED=$((COMPLETED + 1))
        log "OK" "(${IDX}/${TOTAL}) ${RUN_ID} tamamlandi (${ELAPSED}s)."
      elif [[ "${RC}" -eq 0 ]]; then
        FAILED=$((FAILED + 1))
        log "WARN" "(${IDX}/${TOTAL}) ${RUN_ID} 0 koduyla bitti ancak tripinfo.xml/summary.xml eksik veya yarim (${ELAPSED}s)."
        if [[ "${FAIL_FAST}" -eq 1 ]]; then
          log "ERROR" "--fail-fast etkin; kosu durduruluyor."
          exit 1
        fi
      else
        FAILED=$((FAILED + 1))
        log "FAIL" "(${IDX}/${TOTAL}) ${RUN_ID} hata kodu=${RC} (${ELAPSED}s)."
        if [[ "${FAIL_FAST}" -eq 1 ]]; then
          log "ERROR" "--fail-fast etkin; kosu durduruluyor."
          exit 1
        fi
      fi

      # Son kosudan sonra beklemeye gerek yok
      if [[ "${IDX}" -lt "${TOTAL}" && "${PAUSE_SEC}" -gt 0 ]]; then
        log "INFO" "Sonraki kosu oncesi ${PAUSE_SEC}s bekleniyor (pipeline/ClickHouse bosalmasi)..."
        sleep "${PAUSE_SEC}"
      fi
    done
  done
done

BATCH_END="$(date +%s)"
TOTAL_ELAPSED=$((BATCH_END - BATCH_START))

log "INFO" "============================================================"
log "INFO" "Deney kosusu bitti (${TOTAL_ELAPSED}s) -> Tamamlanan: ${COMPLETED}, Atlanan: ${SKIPPED}, Basarisiz: ${FAILED}"
log "INFO" "Log dosyasi: ${LOG_FILE}"
log "INFO" "============================================================"

if [[ "${FAILED}" -gt 0 ]]; then
  exit 1
fi
exit 0
