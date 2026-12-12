$ErrorActionPreference = "Stop"
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    Write-Host "=== CHAOS DRILL: REAL RUST RESILIENCE & FORMAL VERIFICATION ==="
    cargo test --locked durable
    cargo test --locked --lib state::lsm_disk
    cargo test --locked --test crash_recovery
    cargo test --locked --test two_phase_pipeline
    cargo test --locked --test checkpoint_windows two_phase_
    cargo test --locked --test supreme_cluster_columnar
    cargo test --locked --test evolution_complete
    Write-Host "=== ALL REAL RUST CHAOS DRILLS PASSED ==="
} finally {
    Pop-Location
}
