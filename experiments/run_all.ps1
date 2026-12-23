<#
.SYNOPSIS
    YazLab2 - Adaptif Trafik Sinyal Kontrol Sistemi
    Faz 7 Otomatik Deney Kosucusu (Windows PowerShell)
    3 senaryo x 2 yontem (fixed, adaptive) x 3 seed = 18 kosu

.EXAMPLE
    .\experiments\run_all.ps1
    .\experiments\run_all.ps1 -DryRun
    .\experiments\run_all.ps1 -Scenarios @("s1_surge") -Seeds @(4) -Force
#>
[CmdletBinding()]
param(
    [string[]]$Scenarios = @("s0_normal", "s1_surge", "s2_closure"),
    [string[]]$Modes = @("fixed", "adaptive"),
    # Varsayilan seedler 4, 5, 6: karar esikleri seed 1 ve 2 ile ayarlandigi icin
    # ayni seedlerle olcmek sonucu iyimser gosterir (out-of-sample degerlendirme).
    [int[]]$Seeds = @(4, 5, 6),
    [int]$SimEnd = 3600,
    [int]$SimSpeed = 5,
    [int]$SparkWaitSec = 45,
    [int]$PauseSec = 5,
    [string]$ResultsDir = "results",
    [string]$LogFile = "",
    [switch]$Force,
    [switch]$DryRun,
    [switch]$FailFast,
    [switch]$NoKeepAwake
)

$ErrorActionPreference = "Continue"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$RepoRoot = (Resolve-Path (Join-Path $ScriptDir "..")).Path
Push-Location $RepoRoot

$sleepGuardActive = $false

try {
    if ([string]::IsNullOrWhiteSpace($LogFile)) {
        $LogFile = Join-Path $ResultsDir "run_all.log"
    }

    if (-not (Test-Path $ResultsDir)) {
        New-Item -ItemType Directory -Path $ResultsDir -Force | Out-Null
    }

    function Write-Log {
        param(
            [string]$Level,
            [string]$Message
        )
        $ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
        $line = "[$ts] [$Level] $Message"
        Write-Host $line
        Add-Content -Path $LogFile -Value $line -Encoding UTF8
    }

    function Test-RunComplete {
        param(
            [string]$RunDir,
            [int]$ExpectedSimEnd = 3600
        )
        $tripPath = Join-Path $RunDir "tripinfo.xml"
        if (-not (Test-Path $tripPath)) { return $false }
        if ((Get-Item $tripPath).Length -le 0) { return $false }
        $tripTail = (Get-Content -Path $tripPath -Tail 5 -ErrorAction SilentlyContinue) -join "`n"
        if ($tripTail -notmatch "</tripinfos>") { return $false }

        $sumPath = Join-Path $RunDir "summary.xml"
        if (Test-Path $sumPath) {
            if ((Get-Item $sumPath).Length -le 0) { return $false }
            $sumTail = (Get-Content -Path $sumPath -Tail 5 -ErrorAction SilentlyContinue) -join "`n"
            if ($sumTail -notmatch "</summary>") { return $false }
            $matchesAll = [regex]::Matches($sumTail, 'time="([0-9]+(?:\.[0-9]+)?)"')
            if ($matchesAll.Count -gt 0) {
                $lastTime = [double]$matchesAll[$matchesAll.Count - 1].Groups[1].Value
                if ($lastTime -lt ($ExpectedSimEnd - 5)) { return $false }
            }
        }
        return $true
    }

    function Wait-SparkAndDecisionReady {
        param(
            [string]$ExpectedRunId,
            [int]$MinWaitSec = 45,
            [int]$MaxWaitSec = 120
        )
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        $sparkReady = $false
        $decisionReady = $false

        while ($sw.Elapsed.TotalSeconds -lt $MaxWaitSec) {
            if (-not $sparkReady) {
                $sparkLogs = (& docker logs traffic-spark 2>&1) -join "`n"
                if ($sparkLogs -match "Started streaming query") {
                    $sparkReady = $true
                    Write-Log "INFO" ("Spark streaming query hazir (" + [int]$sw.Elapsed.TotalSeconds + "s).")
                }
            }
            if (-not $decisionReady) {
                $decLogs = (& docker logs traffic-decision 2>&1) -join "`n"
                if ($decLogs -match "Kafka partitions assigned" -or $decLogs -match "Decision service started") {
                    $decisionReady = $true
                    Write-Log "INFO" ("Decision servisi hazir (" + [int]$sw.Elapsed.TotalSeconds + "s).")
                }
            }
            if ($sparkReady -and $decisionReady -and $sw.Elapsed.TotalSeconds -ge $MinWaitSec) {
                break
            }
            Start-Sleep -Seconds 3
        }

        if (-not $sparkReady) {
            Write-Log "WARN" "Spark hazirlik mesaji ${MaxWaitSec}s icinde gorulmedi; devam ediliyor."
        }
        $sw.Stop()
    }

    if (-not $DryRun) {
        $dockerCmd = Get-Command docker -ErrorAction SilentlyContinue
        if (-not $dockerCmd) {
            Write-Log "ERROR" "docker komutu bulunamadi. Docker Desktop kurulu ve PATH icinde olmali."
            exit 1
        }

        # Yalnizca bu surec boyunca bilgisayar uykusunu onle (kalici guc ayarini degistirmez)
        if (-not $NoKeepAwake) {
            try {
                if (-not ("SleepGuard.NativeMethods" -as [type])) {
                    Add-Type -Namespace SleepGuard -Name NativeMethods -MemberDefinition @"
[DllImport("kernel32.dll", SetLastError = true)]
public static extern uint SetThreadExecutionState(uint esFlags);
"@
                }
                # ES_CONTINUOUS (0x80000000) | ES_SYSTEM_REQUIRED (0x00000001)
                $esKeepAwake = [uint32]::Parse("80000001", [System.Globalization.NumberStyles]::HexNumber)
                $prevState = [SleepGuard.NativeMethods]::SetThreadExecutionState($esKeepAwake)
                if ($prevState -ne 0) {
                    $sleepGuardActive = $true
                    Write-Log "INFO" "Surec ici uyku korumasi etkin (SetThreadExecutionState: ES_CONTINUOUS|ES_SYSTEM_REQUIRED)."
                }
            } catch {
                Write-Log "WARN" ("Uyku korumasi etkinlestirilemedi: " + $_.Exception.Message)
            }
        }
    }

    $total = $Scenarios.Count * $Modes.Count * $Seeds.Count
    $idx = 0
    $completed = 0
    $skipped = 0
    $failed = 0
    $batchWatch = [System.Diagnostics.Stopwatch]::StartNew()

    Write-Log "INFO" "============================================================"
    Write-Log "INFO" "Faz 7 deney kosusu basliyor: toplam $total kosu"
    Write-Log "INFO" ("Senaryolar: " + ($Scenarios -join ", ") + " | Modlar: " + ($Modes -join ", ") + " | Seedler: " + ($Seeds -join ", "))
    Write-Log "INFO" "SIM_END=$SimEnd | SIM_SPEED=$SimSpeed | SparkWait=${SparkWaitSec}s | Pause=${PauseSec}s | Force=$Force | DryRun=$DryRun"
    Write-Log "INFO" "============================================================"

    $stopAll = $false

    # Senaryo -> Seed -> Mod sirasi: her (senaryo, seed) icin fixed+adaptive cifti pes pese kosar
    foreach ($sc in $Scenarios) {
        if ($stopAll) { break }
        foreach ($seed in $Seeds) {
            if ($stopAll) { break }
            foreach ($mode in $Modes) {
                $idx++
                $runId = "${sc}_${mode}_seed${seed}"
                $runDir = Join-Path $ResultsDir $runId
                $tripInfo = Join-Path $runDir "tripinfo.xml"

                # Tamamlanmis kosu kontrolu (yarim kalmis tripinfo.xml / summary.xml atlanmaz)
                if (-not $Force -and (Test-RunComplete -RunDir $runDir -ExpectedSimEnd $SimEnd)) {
                    $skipped++
                    Write-Log "SKIP" "($idx/$total) $runId -> tam cikti zaten mevcut, atlaniyor."
                    continue
                } elseif (-not $Force -and (Test-Path $tripInfo)) {
                    Write-Log "WARN" "($idx/$total) $runId -> yarim kalmis tripinfo.xml/summary.xml tespit edildi, yeniden calistirilacak."
                }

                if (-not (Test-Path $runDir)) {
                    New-Item -ItemType Directory -Path $runDir -Force | Out-Null
                }

                Write-Log "START" "($idx/$total) $runId (SCENARIO=$sc, CONTROL_MODE=$mode, SEED=$seed, SIM_END=$SimEnd, SIM_SPEED=$SimSpeed)"

                if ($DryRun) {
                    Write-Log "DRYRUN" "docker compose up -d --force-recreate --no-deps spark decision (CONTROL_MODE=$mode RUN_ID=$runId)"
                    Write-Log "DRYRUN" "docker compose run --rm -e SCENARIO=$sc -e CONTROL_MODE=$mode -e SEED=$seed -e RUN_ID=$runId -e SIM_END=$SimEnd -e SIM_SPEED=$SimSpeed sumo-bridge"
                    $completed++
                    continue
                }

                # Ortam degiskenlerini hem docker compose interpolasyonu hem container icin ata
                $env:SCENARIO = $sc
                $env:CONTROL_MODE = $mode
                $env:SEED = "$seed"
                $env:RUN_ID = $runId
                $env:SIM_END = "$SimEnd"
                $env:SIM_SPEED = "$SimSpeed"
                $env:CLEAN_CHECKPOINT_ON_START = "true"

                $runWatch = [System.Diagnostics.Stopwatch]::StartNew()
                # Spark (temiz checkpoint) ve karar servisini bu kosunun CONTROL_MODE ve RUN_ID degerleriyle yeniden baslat
                & docker compose up -d --force-recreate --no-deps spark decision 2>&1 |
                    ForEach-Object { Add-Content -Path $LogFile -Value "$_" -Encoding UTF8 }

                Wait-SparkAndDecisionReady -ExpectedRunId $runId -MinWaitSec $SparkWaitSec -MaxWaitSec 120

                $output = & docker compose run --rm `
                    -e "SCENARIO=$sc" `
                    -e "CONTROL_MODE=$mode" `
                    -e "SEED=$seed" `
                    -e "RUN_ID=$runId" `
                    -e "SIM_END=$SimEnd" `
                    -e "SIM_SPEED=$SimSpeed" `
                    sumo-bridge 2>&1
                $rc = $LASTEXITCODE
                $runWatch.Stop()
                $elapsed = [int]$runWatch.Elapsed.TotalSeconds

                if ($output) {
                    $output | ForEach-Object { Add-Content -Path $LogFile -Value "$_" -Encoding UTF8 }
                }

                $isComplete = Test-RunComplete -RunDir $runDir -ExpectedSimEnd $SimEnd
                if ($rc -eq 0 -and $isComplete) {
                    $completed++
                    Write-Log "OK" "($idx/$total) $runId tamamlandi (${elapsed}s)."
                } elseif ($rc -eq 0) {
                    $failed++
                    Write-Log "WARN" "($idx/$total) $runId 0 koduyla bitti ancak tripinfo.xml/summary.xml eksik veya yarim (${elapsed}s)."
                    if ($FailFast) {
                        Write-Log "ERROR" "-FailFast etkin; kosu durduruluyor."
                        $stopAll = $true
                        break
                    }
                } else {
                    $failed++
                    Write-Log "FAIL" "($idx/$total) $runId hata kodu=$rc (${elapsed}s)."
                    if ($FailFast) {
                        Write-Log "ERROR" "-FailFast etkin; kosu durduruluyor."
                        $stopAll = $true
                        break
                    }
                }

                if ($idx -lt $total -and $PauseSec -gt 0) {
                    Write-Log "INFO" "Sonraki kosu oncesi ${PauseSec}s bekleniyor (pipeline/ClickHouse bosalmasi)..."
                    Start-Sleep -Seconds $PauseSec
                }
            }
        }
    }

    $batchWatch.Stop()
    $totalElapsed = [int]$batchWatch.Elapsed.TotalSeconds

    Write-Log "INFO" "============================================================"
    Write-Log "INFO" "Deney kosusu bitti (${totalElapsed}s) -> Tamamlanan: $completed, Atlanan: $skipped, Basarisiz: $failed"
    Write-Log "INFO" "Log dosyasi: $LogFile"
    Write-Log "INFO" "============================================================"

    if ($failed -gt 0) {
        exit 1
    }
    exit 0
}
finally {
    if ($sleepGuardActive) {
        try {
            $esRelease = [uint32]::Parse("80000000", [System.Globalization.NumberStyles]::HexNumber)
            [void][SleepGuard.NativeMethods]::SetThreadExecutionState($esRelease)
        } catch {}
    }
    Pop-Location
}
