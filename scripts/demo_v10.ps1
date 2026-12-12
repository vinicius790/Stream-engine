$ErrorActionPreference = "Stop"
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    Write-Host "=== STREAM ENGINE v10.0 — REAL RUST SHOWCASE ==="
    cargo run --locked --quiet -- saba -n 10000 --window 100 --slide 5
    cargo run --locked --quiet -- lakehouse --window-ms 1000
    cargo run --locked --quiet -- sql --query "SELECT region, COUNT(*) FROM orders GROUP BY region"
    cargo run --locked --quiet -- cluster-sim --workers 5 --parallelism 8 --splits 16
    cargo run --locked --quiet --example supreme_pipeline
    Write-Host "Showcase concluído."
} finally {
    Pop-Location
}
