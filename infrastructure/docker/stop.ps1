param(
    [switch]$Benchmark
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
Set-Location $repoRoot

$composeArgs = @('--env-file', '.env', '-f', 'compose.yaml')
if ($Benchmark) {
    $composeArgs += @('-f', 'compose.benchmark.yaml', '--profile', 'benchmark')
}
else {
    $composeArgs += @('--profile', 'dev')
}

& docker compose @composeArgs down
if ($LASTEXITCODE -ne 0) {
    throw "Docker Compose shutdown failed with exit code $LASTEXITCODE."
}
