param(
    [switch]$Benchmark
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
Set-Location $repoRoot

if (-not (Test-Path '.env')) {
    throw 'Missing .env. Copy .env.example to .env and set local passwords first.'
}

$composeArgs = @('--env-file', '.env', '-f', 'compose.yaml')
if ($Benchmark) {
    $composeArgs += @('-f', 'compose.benchmark.yaml', '--profile', 'benchmark')
}
else {
    $composeArgs += @('--profile', 'dev')
}

& docker compose @composeArgs up -d --build --wait --wait-timeout 180
if ($LASTEXITCODE -ne 0) {
    throw "Docker Compose startup failed with exit code $LASTEXITCODE."
}

& docker compose @composeArgs ps
if ($LASTEXITCODE -ne 0) {
    throw "Unable to report Docker Compose status (exit code $LASTEXITCODE)."
}
