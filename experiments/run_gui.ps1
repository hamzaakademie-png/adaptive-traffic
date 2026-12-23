# SUMO'yu görsel pencerede (sumo-gui) çalıştırır; Kafka, Spark, karar servisi,
# ClickHouse ve Grafana Docker'da çalışmaya devam eder.
# Kullanım (proje kök klasöründe):
#   .\experiments\run_gui.ps1                                  # s1_surge, adaptive, seed 1
#   .\experiments\run_gui.ps1 -Scenario s2_closure -Mode fixed -Seed 2
param(
    [ValidateSet("s0_normal", "s1_surge", "s2_closure")] [string]$Scenario = "s1_surge",
    [ValidateSet("adaptive", "fixed")] [string]$Mode = "adaptive",
    [int]$Seed = 1,
    [int]$SimEnd = 3600,
    [double]$SimSpeed = 5,
    [string]$RunId = ""
)
$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
if (-not $RunId) { $RunId = "gui_${Scenario}_${Mode}_seed${Seed}_$(Get-Date -Format HHmmss)" }

Write-Host "Docker servisleri hazırlanıyor (mod: $Mode)..."
docker compose up -d kafka kafka-init clickhouse grafana | Out-Null
$env:CONTROL_MODE = $Mode; $env:RUN_ID = $RunId
docker compose up -d --force-recreate spark decision | Out-Null
Start-Sleep -Seconds 40

$env:SUMO_BINARY = "sumo-gui"
$env:KAFKA_BOOTSTRAP = "localhost:19092"
$env:NETWORK_DIR = "networks/izmit"
$env:RESULTS_DIR = "results"
$env:SCENARIO = $Scenario; $env:SEED = "$Seed"; $env:SIM_END = "$SimEnd"; $env:SIM_SPEED = "$SimSpeed"
Write-Host "SUMO penceresi açılıyor. run_id = $RunId"
Write-Host "Grafana: http://localhost:3000/d/adaptive-traffic-live  (üstten run_id = $RunId seçin)"
python services/sumo_bridge/bridge.py
