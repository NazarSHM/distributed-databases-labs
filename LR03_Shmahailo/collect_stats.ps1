param([ValidateSet("baseline","optimized")][string]$Phase = "baseline")
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$ks = "solar_lr03_shmahailo"
$nodes = "cassandra1","cassandra2","cassandra3"
$tables = @("telemetry_simple","telemetry_hourly","telemetry_daily","hourly_aggregates")
if ($Phase -eq "optimized") { $tables += @("mv_hourly_by_irradiance","mv_hourly_by_cloud") }
New-Item -ItemType Directory -Force results | Out-Null
if (Test-Path "results/tablestats_${Phase}_cassandra1.txt") {
    throw "Existing $Phase statistics: preserve old evidence; do not overwrite."
}
foreach ($node in $nodes) {
    docker compose exec -T $node nodetool flush $ks
    if ($LASTEXITCODE -ne 0) { throw "Flush failed: $node" }
}
foreach ($node in $nodes) {
    docker compose exec -T $node nodetool tablestats $ks | Set-Content "results/tablestats_${Phase}_$node.txt" -Encoding UTF8
    if ($LASTEXITCODE -ne 0) { throw "tablestats failed: $node" }
    docker compose exec -T $node nodetool compactionstats | Set-Content "results/compactionstats_${Phase}_$node.txt" -Encoding UTF8
    if ($LASTEXITCODE -ne 0) { throw "compactionstats failed: $node" }
    foreach ($table in $tables) {
        docker compose exec -T $node nodetool tablehistograms $ks $table | Set-Content "results/histogram_${Phase}_${node}_${table}.txt" -Encoding UTF8
        if ($LASTEXITCODE -ne 0) { throw "histogram failed: $node/$table" }
    }
}
Write-Host "SUCCESS: $Phase SSTable metrics and histograms saved."
