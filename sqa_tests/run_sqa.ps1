# Run from PowerShell on Windows with Docker Desktop using Linux containers.
# No repository edits, no production connections, no published database ports.
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
Push-Location $root
$started = $false
$work = $null
$db = $null
try {
    $commit = (git rev-parse --short HEAD).Trim()
    if ($LASTEXITCODE -ne 0) { throw 'Cannot identify repository commit.' }
    git merge-base --is-ancestor 3791488 HEAD
    if ($LASTEXITCODE -ne 0) { throw 'Stage 2 commit 3791488 is not present. Synchronize first.' }
    git diff --quiet HEAD --
    if ($LASTEXITCODE -ne 0) { throw 'Tracked source is modified. Preserve your work and review before running.' }
    docker info --format '{{.ServerVersion}}'
    if ($LASTEXITCODE -ne 0) { throw 'Docker engine is not available.' }

    $suffix = [guid]::NewGuid().ToString('N').Substring(0,12)
    $db = "smartstock-sqa-$suffix"
    $dbName = "smartstock_sqa_$suffix"
    $admin = [guid]::NewGuid().ToString('N')
    $app = [guid]::NewGuid().ToString('N')
    $token = [guid]::NewGuid().ToString('N')
    $work = Join-Path $env:TEMP "SmartStock-SQA-suite-$suffix"
    $evidence = Join-Path (Split-Path $root -Parent) "SmartStock_SQA_Evidence_$commit"
    New-Item -ItemType Directory -Force -Path $work,$evidence | Out-Null
    $log = Join-Path $evidence "independent-automated-$suffix.log"
    @("Tested commit: $commit", "Run ID: $suffix", "Started: $(Get-Date -Format o)") | Set-Content $log
    git archive --format=zip --output="$work\source.zip" HEAD
    if ($LASTEXITCODE -ne 0) { throw 'Source archive failed.' }
    Expand-Archive "$work\source.zip" -DestinationPath "$work\source"

    Write-Host "`n=== START DISPOSABLE POSTGRESQL ===" -ForegroundColor Cyan
    docker run -d --rm --name $db -e "POSTGRES_PASSWORD=$admin" postgres:16-alpine -p 15432
    if ($LASTEXITCODE -ne 0) { throw 'Database startup failed.' }
    $started = $true
    $ready = $false
    for ($i=0; $i -lt 60; $i++) {
        docker exec $db pg_isready -h 127.0.0.1 -p 15432 -U postgres | Out-Null
        if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        Start-Sleep -Seconds 2
    }
    if (-not $ready) { throw 'PostgreSQL was not ready.' }
    @"
CREATE ROLE smartstock_sqa LOGIN PASSWORD '$app';
CREATE DATABASE $dbName OWNER smartstock_sqa;
"@ | docker exec -i $db psql -U postgres -p 15432 -d postgres -v ON_ERROR_STOP=1
    if ($LASTEXITCODE -ne 0) { throw 'Database creation failed.' }
    @"
CREATE TABLE sqa_guard (token TEXT NOT NULL);
INSERT INTO sqa_guard VALUES ('$token');
GRANT SELECT ON sqa_guard TO smartstock_sqa;
"@ | docker exec -i $db psql -U postgres -p 15432 -d $dbName -v ON_ERROR_STOP=1
    if ($LASTEXITCODE -ne 0) { throw 'Test guard initialization failed.' }

    Write-Host "`n=== EXECUTE INDEPENDENT UNITTEST SUITE ===" -ForegroundColor Cyan
    docker run --rm `
        --network "container:$db" `
        -e 'SMARTSTOCK_DB_HOST=127.0.0.1' `
        -e 'SMARTSTOCK_DB_PORT=15432' `
        -e "SMARTSTOCK_DB_NAME=$dbName" `
        -e 'SMARTSTOCK_DB_USER=smartstock_sqa' `
        -e "SMARTSTOCK_DB_PASSWORD=$app" `
        -e "SQA_DISPOSABLE_TOKEN=$token" `
        --mount "type=bind,source=$work\source,target=/source,readonly" `
        --mount "type=bind,source=$PSScriptRoot,target=/sqa,readonly" `
        python:3.13-slim sh -c 'set -e; exec 2>&1; mkdir -p /work /root/tmp; chmod 700 /root/tmp; cp -R /source/. /work/; cd /work; mkdir -p sqa_tests; cp /sqa/*.py sqa_tests/; python --version; python -m pip install --quiet --disable-pip-version-check --root-user-action=ignore -r requirements.txt; python -m unittest discover -s sqa_tests -t . -v' | Tee-Object -FilePath $log -Append
    $testExit = $LASTEXITCODE
    @("Test Exit Code: $testExit", "Finished: $(Get-Date -Format o)") | Tee-Object -FilePath $log -Append
    Write-Host "Evidence: $log"
    Get-FileHash $log -Algorithm SHA256 | Format-List
    if ($testExit -ne 0) { throw 'Independent suite returned errors or failures. Preserve this log for SQA review.' }
}
finally {
    if ($started) { docker rm -f $db | Out-Null }
    if ($work -and (Test-Path -LiteralPath $work)) { Remove-Item -LiteralPath $work -Recurse -Force }
    Pop-Location
}
