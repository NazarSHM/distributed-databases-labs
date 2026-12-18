$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$ks = "solar_lr03_shmahailo"
New-Item -ItemType Directory -Force results | Out-Null
if (!(Test-Path results/cluster_after_mv_enable.txt)) { throw "Enable materialized views first." }
foreach ($object in "irradiance","cloud") {
    docker run --rm --name opt-create-shmahailo-lr03 --network lr03_shmahailo_default -v "$($PWD.Path):/app" cassandra-python-shmahailo-lr03 python -u optimize_shmahailo.py --create $object
    if ($LASTEXITCODE -ne 0) { throw "Create $object failed" }
    $view = "mv_hourly_by_$object"
    $done = $false
    for ($i=0; $i -lt 60; $i++) {
        $state = docker compose exec -T cassandra1 nodetool viewbuildstatus $ks $view
        $code = $LASTEXITCODE
        $state | Tee-Object -FilePath "results/viewbuild_$object.txt" -Append
        if ($code -eq 0 -and ($state -join " ") -match "has finished building") { $done = $true; break }
        Start-Sleep -Seconds 10
    }
    if (!$done) { throw "View $view still incomplete; preserve all data, review logs." }
}
docker run --rm --name opt-create-shmahailo-lr03 --network lr03_shmahailo_default -v "$($PWD.Path):/app" cassandra-python-shmahailo-lr03 python -u optimize_shmahailo.py --create index
if ($LASTEXITCODE -ne 0) { throw "Create index failed" }
$nodes = "cassandra1","cassandra2","cassandra3"
foreach ($node in $nodes) {
    docker compose cp index_status.cql "${node}:/tmp/index_status.cql"
    if ($LASTEXITCODE -ne 0) { throw "Index status file copy failed: $node" }
}
$ready = $false
for ($i=0; $i -lt 60; $i++) {
    $ready = $true
    foreach ($node in $nodes) {
        $state = docker compose exec -T $node cqlsh -f /tmp/index_status.cql
        $code = $LASTEXITCODE
        $state | Tee-Object -FilePath "results/index_status_$node.txt"
        if ($code -ne 0 -or ($state -join " ") -notmatch "hourly_weather_idx") { $ready = $false }
    }
    if ($ready) { break }
    Start-Sleep -Seconds 10
}
if (!$ready) { throw "Index build is not confirmed on all 3 nodes; preserve evidence." }
Write-Host "SUCCESS: both views built and index marked built on all nodes."
