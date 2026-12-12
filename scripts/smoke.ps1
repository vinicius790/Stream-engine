# Smoke test para Windows PowerShell / pwsh (espelha scripts/smoke.sh).
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')

$base = if ($env:TEMP) { $env:TEMP } else { [System.IO.Path]::GetTempPath() }
$smoke = Join-Path $base ("stream-engine-smoke-" + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $smoke | Out-Null

function Invoke-Checked { param([string[]]$Cmd)
  $out = & $Cmd[0] $Cmd[1..($Cmd.Length-1)] 2>&1 | Out-String
  if ($LASTEXITCODE -ne 0) { Write-Host $out; throw "falhou: $($Cmd -join ' ')" }
  return $out
}

try {
  Write-Host '== cargo test =='
  Invoke-Checked @('cargo','test','--all-targets','--locked','--quiet') | Out-Null
  $offs = Join-Path $smoke 'offsets.json'
  $run = { param($o) Invoke-Checked @('cargo','run','--locked','--quiet','--','run','-i','data/telemetry.jsonl','-o',(Join-Path $smoke $o),'--offsets',$offs,'--window-ms','1000','--agg','count') }

  Write-Host '== CLI run (count) =='
  & $run 'windows.jsonl' | Write-Host
  if ((Get-Item (Join-Path $smoke 'windows.jsonl')).Length -eq 0) { throw 'output vazio' }

  Write-Host '== offsets =='
  Invoke-Checked @('cargo','run','--locked','--quiet','--','offsets','--path',$offs) | Write-Host

  Write-Host '== resume (esperado 0 novos records) =='
  $o2 = & $run 'windows2.jsonl'; Write-Host $o2
  if ($o2 -notmatch 'records_in=0') { throw 'resume reprocessou records' }

  Write-Host '== bench in-memory =='
  Invoke-Checked @('cargo','run','--locked','--quiet','--','bench','-n','1000','--keys','4') | Out-Null

  Write-Host '== example interval_join =='
  Invoke-Checked @('cargo','run','--locked','--quiet','--example','interval_join') | Out-Null

  Write-Host '== v10 enterprise subcommands =='
  Invoke-Checked @('cargo','run','--locked','--quiet','--','saba','-n','1000','--window','10','--slide','2') | Out-Null
  Invoke-Checked @('cargo','run','--locked','--quiet','--','cluster-sim','--workers','3') | Out-Null
  Invoke-Checked @('cargo','run','--locked','--quiet','--','sql') | Out-Null

  Write-Host 'smoke OK'
} finally {
  Remove-Item -Recurse -Force $smoke -ErrorAction SilentlyContinue
}
