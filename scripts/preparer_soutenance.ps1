# Prepare la demonstration de la soutenance : Docker, cluster et verifications.
# Usage, depuis le dossier du projet :
#   powershell -ExecutionPolicy Bypass -File scripts\preparer_soutenance.ps1

$ErrorActionPreference = "Continue"
Set-Location (Split-Path $PSScriptRoot -Parent)

function Etape($texte) { Write-Host "`n== $texte" -ForegroundColor Cyan }
function Ok($texte) { Write-Host "  OK   $texte" -ForegroundColor Green }
function Ko($texte) { Write-Host "  KO   $texte" -ForegroundColor Red; $script:erreurs++ }
$erreurs = 0

Etape "Moteur Docker"
docker version --format '{{.Server.Version}}' 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    $exe = "$env:LOCALAPPDATA\Programs\DockerDesktop\Docker Desktop.exe"
    Write-Host "  Demarrage de Docker Desktop..."
    Start-Process $exe
    for ($i = 0; $i -lt 60; $i++) {
        Start-Sleep 3
        docker version --format '{{.Server.Version}}' 2>$null | Out-Null
        if ($LASTEXITCODE -eq 0) { break }
    }
}
if ($LASTEXITCODE -eq 0) { Ok "Docker repond" } else { Ko "Docker ne repond pas"; exit 1 }

Etape "Conteneurs du projet"
docker compose start 2>&1 | Out-Null
Start-Sleep 15
$attendus = 'jupyter', 'kafka', 'minio', 'spark-master', 'spark-worker-1', 'spark-worker-2'
$etat = docker compose ps --format '{{.Service}} {{.Status}}'
foreach ($service in $attendus) {
    if ($etat | Where-Object { $_ -match "^$service Up" }) { Ok $service } else { Ko "$service n'est pas demarre" }
}

Etape "Cluster Spark"
$master = $null
for ($i = 0; $i -lt 10; $i++) {
    try { $master = curl.exe -s -m 5 http://localhost:8080/json/ | ConvertFrom-Json } catch {}
    if ($master -and $master.aliveworkers -eq 2) { break }
    Start-Sleep 3
}
if ($master -and $master.aliveworkers -eq 2) { Ok "2 Workers actifs, $($master.cores) coeurs" } else { Ko "les 2 Workers ne sont pas actifs" }
if ($master -and $master.activeapps.Count -gt 0) { Ko "une application Spark tourne deja : l'arreter avant la demo" } else { Ok "aucune application en cours" }

Etape "Horloges (MinIO refuse les requetes si l'horloge de Docker est decalee)"
$hote = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$minio = [long](docker compose exec -T minio date -u +%s)
$ecart = [math]::Abs($hote - $minio)
if ($ecart -lt 60) { Ok "ecart de $ecart s" } else { Ko "ecart de $ecart s : lancer 'wsl --shutdown' puis relancer ce script" }

Etape "Kafka et donnees"
$topic = docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders 2>$null
if ($topic -match 'PartitionCount: 3') { Ok "topic orders, 3 partitions" } else { Ko "topic orders introuvable" }
$lac = docker compose run --rm --entrypoint mc minio-init ls local/lake/gold/ 2>$null
foreach ($dossier in 'graph_analysis', 'kpi_city_10min') {
    if ($lac -match $dossier) { Ok "gold/$dossier present" } else { Ko "gold/$dossier absent" }
}

Etape "Captures de secours"
foreach ($fichier in 'captures\partie6\p6_motif_livreur.png', 'captures\partie6\p6_lecture_par_ville.png', 'captures\partie5\verification.log', 'rapport\rapport_jalon2.pdf') {
    if (Test-Path $fichier) { Ok $fichier } else { Ko "$fichier absent" }
}

Etape "Bilan"
if ($erreurs -eq 0) {
    Write-Host "  Tout est pret. Onglets a ouvrir :" -ForegroundColor Green
    Write-Host "    http://localhost:8080   Spark Master"
    Write-Host "    http://localhost:4040   Spark UI (une fois le pipeline lance)"
    Write-Host "    http://localhost:9001   Console MinIO (minioadmin / minioadmin)"
} else {
    Write-Host "  $erreurs probleme(s) a corriger avant la demo." -ForegroundColor Red
}
