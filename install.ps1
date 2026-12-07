#Requires -Version 5.1
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'

function Install-Prerequisite([string]$PackageId) {
    if (-not (Get-Command winget.exe -ErrorAction SilentlyContinue)) {
        throw "Install Windows App Installer to get WinGet, or install $PackageId manually and rerun setup."
    }
    & winget.exe install --exact --id $PackageId --source winget --accept-source-agreements --accept-package-agreements
    if ($LASTEXITCODE -ne 0) { throw "WinGet failed to install $PackageId (exit $LASTEXITCODE)." }
    $env:Path = "$env:Path;$([Environment]::GetEnvironmentVariable('Path', 'Machine'));$([Environment]::GetEnvironmentVariable('Path', 'User'))"
}

function Find-Python312 {
    $ErrorActionPreference = 'Continue'
    if (Get-Command py.exe -ErrorAction SilentlyContinue) {
        $exe = & py.exe -3.12 -c 'import sys; print(sys.executable)' 2>$null
        if ($LASTEXITCODE -eq 0 -and $exe) { return $exe }
    }
    foreach ($exe in @("$env:LOCALAPPDATA\Programs\Python\Python312\python.exe", "$env:ProgramFiles\Python312\python.exe")) {
        if (Test-Path -LiteralPath $exe -PathType Leaf) { return $exe }
    }
    $candidates = Get-Command python.exe -CommandType Application -ErrorAction SilentlyContinue
    foreach ($candidate in $candidates) {
        if ($candidate.Path -like '*\Microsoft\WindowsApps\python.exe') { continue }
        & $candidate.Path -c 'import sys; sys.exit(sys.version_info[:2] != (3, 12))' 2>$null
        if ($LASTEXITCODE -eq 0) { return $candidate.Path }
    }
}

function Test-Node([string]$Directory) {
    $exe = Join-Path $Directory 'node.exe'
    if (-not (Test-Path -LiteralPath $exe) -or -not (Test-Path -LiteralPath (Join-Path $Directory 'npm.cmd'))) { return $false }
    $version = [version]((& $exe --version) -replace '^v', '')
    return ($version -ge [version]'22.12' -or ($version.Major -eq 20 -and $version -ge [version]'20.19'))
}

$venv = Join-Path $PSScriptRoot '.venv'
$python = Join-Path $venv 'Scripts\python.exe'
if (-not (Test-Path -LiteralPath $venv)) {
    $basePython = Find-Python312
    if (-not $basePython) {
        Install-Prerequisite 'Python.Python.3.12'
        $basePython = Find-Python312
    }
    if (-not $basePython) { throw 'Open a new PowerShell window and rerun setup so it can find Python 3.12.' }
    & $basePython -m venv $venv
    if ($LASTEXITCODE -ne 0) { throw "Could not create $venv." }
}
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw "Rename the incomplete environment at $venv and rerun setup." }
& $python -c 'import sys; sys.exit(sys.version_info < (3, 11) or sys.prefix == sys.base_prefix)'
if ($LASTEXITCODE -ne 0) { throw "Rename the broken or incompatible environment at $venv and rerun setup." }

$node = Get-Command node.exe -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
if ($node -and (Test-Node (Split-Path -Parent $node.Path))) {
    $nodeDir = Split-Path -Parent $node.Path
} else {
    Install-Prerequisite 'OpenJS.NodeJS.LTS'
    $nodeDir = Join-Path $env:ProgramFiles 'nodejs'
    if (-not (Test-Node $nodeDir)) { throw 'Install a current Node.js LTS with npm and rerun setup.' }
}
$env:Path = "$nodeDir;$env:Path"
& $python (Join-Path $PSScriptRoot 'vue-dashboard\install.py')
if ($LASTEXITCODE -ne 0) { throw "Dashboard installation failed (exit $LASTEXITCODE). Fix the error above and rerun setup." }
Write-Host 'Setup complete. From this repository, run these commands in separate PowerShell windows:'
Write-Host '  cd vue-dashboard\backend'
Write-Host '  ..\..\.venv\Scripts\pinnacle.exe start --debug'
Write-Host ''
Write-Host '  cd vue-dashboard\frontend'
Write-Host '  npm.cmd run dev'
Write-Host 'Open http://localhost:5173 in your browser.'
