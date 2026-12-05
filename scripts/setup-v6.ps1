$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
java -version
if ($LASTEXITCODE -ne 0) { throw 'Install Java 17 first' }
py -3.11 -m venv .venv-v6
if ($LASTEXITCODE -ne 0) { throw 'Python 3.11 venv setup failed' }
$python = (Resolve-Path '.venv-v6\Scripts\python.exe').Path
& $python -m pip install --upgrade pip
if ($LASTEXITCODE -ne 0) { throw 'pip upgrade failed' }
& $python -m pip install torch --index-url https://download.pytorch.org/whl/cpu
if ($LASTEXITCODE -ne 0) { throw 'PyTorch install failed' }
& $python -m pip install -r fintel_v6/requirements.txt
if ($LASTEXITCODE -ne 0) { throw 'Dependency installation failed' }
if (-not (Test-Path '.env.v6')) { Copy-Item '.env.v6.example' '.env.v6' }
& $python -m compileall -q fintel_v6
& $python -m pytest -q tests_v6
if ($LASTEXITCODE -ne 0) { throw 'Tests failed' }
