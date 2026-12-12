$ErrorActionPreference = "Stop"
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    cargo check --lib --no-default-features --locked
    cargo fmt --all -- --check
    cargo clippy --all-targets --locked -- -D warnings
    cargo test --all-targets --locked
    cargo test --doc --locked
    $env:RUSTDOCFLAGS = "-D warnings"
    try { cargo doc --no-deps --locked } finally { Remove-Item Env:RUSTDOCFLAGS -ErrorAction SilentlyContinue }
    cargo bench --no-run --locked
    python tools/verify_vectors.py
    python tools/verify_ac.py
    & (Join-Path $PSScriptRoot "chaos_drill.ps1")
    & (Join-Path $PSScriptRoot "smoke.ps1")
    Write-Host "VERIFICATION GATE PASSED"
} finally {
    Pop-Location
}
