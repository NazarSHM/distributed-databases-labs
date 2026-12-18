$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$nodes = "cassandra1","cassandra2","cassandra3"
New-Item -ItemType Directory -Force results | Out-Null
foreach ($node in $nodes) {
    docker compose cp enable_mv.sh "${node}:/tmp/enable_mv.sh"
    if ($LASTEXITCODE -ne 0) { throw "Copy failed: $node" }
    docker compose exec -T --user root $node sh /tmp/enable_mv.sh | Tee-Object -FilePath "results/mv_config_$node.txt"
    if ($LASTEXITCODE -ne 0) { throw "MV configuration failed: $node" }
    docker compose restart $node
    if ($LASTEXITCODE -ne 0) { throw "Restart failed: $node" }
    docker compose up -d --no-recreate --wait --wait-timeout 300 $node
    if ($LASTEXITCODE -ne 0) { throw "Health check failed: $node" }
}
docker compose exec -T cassandra1 nodetool status solar_lr03_shmahailo | Tee-Object -FilePath results/cluster_after_mv_enable.txt
if ($LASTEXITCODE -ne 0) { throw "Cluster status failed" }
Write-Host "Check all three nodes are UN before creating views."
