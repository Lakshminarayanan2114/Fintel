$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
$python = (Resolve-Path '.venv-v6\Scripts\python.exe').Path
$env:PYSPARK_PYTHON = $python
$env:PYSPARK_DRIVER_PYTHON = $python
$env:OMP_NUM_THREADS = '2'
$env:MKL_NUM_THREADS = '2'
$env:TOKENIZERS_PARALLELISM = 'false'
# Native infrastructure is supported: set V6_EXTERNAL_INFRA=true.
if ($env:V6_EXTERNAL_INFRA -ne 'true') {
    if ($env:EXTERNAL_POSTGRES -eq 'true') {
        docker compose --env-file .env.v6 -f compose.v6.yml -p fintelv6 up -d kafka
    } else {
        docker compose --env-file .env.v6 -f compose.v6.yml -p fintelv6 up -d
    }
    if ($LASTEXITCODE -ne 0) { throw 'Infrastructure startup failed' }
}
& $python -m fintel_v6.supervisor
