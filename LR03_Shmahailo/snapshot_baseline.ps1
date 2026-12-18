$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$ks = "solar_lr03_shmahailo"
$nodes = "cassandra1","cassandra2","cassandra3"
New-Item -ItemType Directory -Force results | Out-Null
if (Test-Path "results/snapshot_tag.txt") {
    throw "Snapshot tag already exists; preserve the first backup and evidence."
}
$tag = "lr03_baseline_" + (Get-Date -Format "yyyyMMdd_HHmmss")
$tag | Set-Content results/snapshot_tag.txt -Encoding UTF8
foreach ($node in $nodes) {
    docker compose exec -T $node nodetool snapshot -t $tag $ks | Tee-Object -FilePath "results/snapshot_$node.txt"
    if ($LASTEXITCODE -ne 0) { throw "Snapshot failed: $node" }
    docker compose exec -T $node nodetool listsnapshots | Tee-Object -FilePath "results/listsnapshots_$node.txt"
    if ($LASTEXITCODE -ne 0) { throw "List snapshots failed: $node" }
}
Write-Host "SUCCESS: snapshot $tag created on all 3 nodes; local volume backup."
