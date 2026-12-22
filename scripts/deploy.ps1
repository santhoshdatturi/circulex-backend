<#
.SYNOPSIS
Deploys circulex-backend to the circulex-backend-prod EC2 instance via AWS SSM.

.DESCRIPTION
Fetches origin/main and hard-resets the remote repository at /opt/circulex/circulex-backend
so force pushes deploy cleanly, syncs dependencies with uv, applies Alembic database
migrations using DATABASE_URL_UNPOOLED (via ENV=production AWS config), seeds missing
baseline pricing catalog rows, restarts circulex-api and circulex-worker, verifies
systemd status, and checks /health.

.PARAMETER InstanceId
Target EC2 instance ID. Defaults to i-0333fd079f9226ecb (circulex-backend-prod).

.PARAMETER Region
AWS region of the EC2 instance and production Secrets/SSM config. Defaults to ap-south-2.

.PARAMETER Branch
Git branch to deploy. Defaults to main.

.PARAMETER Remote
Git remote name. Defaults to origin.

.PARAMETER RepoDir
Repository path on the EC2 instance. Defaults to /opt/circulex/circulex-backend.

.PARAMETER SkipMigrations
Skip running `uv run alembic upgrade head` before restarting the services.

.PARAMETER Force
Deploy even if the target commit message contains [skip-deploy] or [no-deploy].

.PARAMETER DryRun
Check current HEAD, remote target commit, unpooled DB target, and service status without modifying state.

.PARAMETER TimeoutSeconds
Maximum seconds to wait for the SSM command to finish. Defaults to 180.

.EXAMPLE
.\scripts\deploy.ps1

.EXAMPLE
.\scripts\deploy.ps1 -DryRun

.EXAMPLE
.\scripts\deploy.ps1 -SkipMigrations
#>

[CmdletBinding()]
param(
    [string]$InstanceId = "i-0333fd079f9226ecb",
    [string]$Region = "ap-south-2",
    [string]$Branch = "main",
    [string]$Remote = "origin",
    [string]$RepoDir = "/opt/circulex/circulex-backend",
    [switch]$SkipMigrations,
    [switch]$Force,
    [switch]$DryRun,
    [int]$TimeoutSeconds = 180
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if (-not (Get-Command aws -ErrorAction SilentlyContinue)) {
    throw "AWS CLI ('aws') was not found in PATH."
}

Write-Host "==> Checking SSM status for instance $InstanceId ($Region)..."
$pingStatus = aws ssm describe-instance-information `
    --region $Region `
    --filters "Key=InstanceIds,Values=$InstanceId" `
    --query "InstanceInformationList[0].PingStatus" `
    --output text

if ($LASTEXITCODE -ne 0 -or $pingStatus -ne "Online") {
    throw "Instance $InstanceId is not online in AWS SSM (PingStatus='$pingStatus')."
}

$skipMigrationsFlag = if ($SkipMigrations.IsPresent) { "true" } else { "false" }
$forceDeployFlag = if ($Force.IsPresent) { "true" } else { "false" }
$dryRunFlag = if ($DryRun.IsPresent) { "true" } else { "false" }

$remoteCommands = @(
    "#!/usr/bin/env bash",
    "set -euo pipefail",
    "APP_USER='ubuntu'",
    "REPO_DIR='$RepoDir'",
    "REMOTE='$Remote'",
    "BRANCH='$Branch'",
    "AWS_REGION='$Region'",
    "UV_BIN='/home/ubuntu/.local/bin/uv'",
    "HEALTH_URL='http://127.0.0.1:8000/health'",
    "SKIP_MIGRATIONS='$skipMigrationsFlag'",
    "FORCE_DEPLOY='$forceDeployFlag'",
    "DRY_RUN='$dryRunFlag'",
    "run_ubuntu() { sudo -iu `"`$APP_USER`" bash -lc `"`$1`"; }",
    "echo '==> Current HEAD:'",
    "BEFORE_COMMIT=`$(run_ubuntu `"cd '`$REPO_DIR' && git log -1 --oneline`")",
    "echo `"    `$BEFORE_COMMIT`"",
    "if [[ `"`$DRY_RUN`" == 'true' ]]; then",
    "  echo `"==> Dry run: checking `$REMOTE/`$BRANCH and unpooled DB config without modifying state...`"",
    "  run_ubuntu `"cd '`$REPO_DIR' && git ls-remote '`$REMOTE' 'refs/heads/`$BRANCH'`"",
    "  run_ubuntu `"cd '`$REPO_DIR' && ENV=production AWS_REGION='`$AWS_REGION' '`$UV_BIN' run python -c 'from app.core.config import settings; u = settings.DATABASE_URL_UNPOOLED; assert u, \`"DATABASE_URL_UNPOOLED is empty\`"; print(\`"    Unpooled DB target:\`", u.split(\`"@\`")[-1])'`"",
    "  systemctl is-active circulex-api circulex-worker",
    "  exit 0",
    "fi",
    "echo `"==> Fetching `$REMOTE/`$BRANCH (force-push safe)...`"",
    "run_ubuntu `"cd '`$REPO_DIR' && git fetch --prune '`$REMOTE' '+refs/heads/`$BRANCH:refs/remotes/`$REMOTE/`$BRANCH'`"",
    "TARGET_MSG=`$(run_ubuntu `"cd '`$REPO_DIR' && git log -1 --format=%B '`$REMOTE/`$BRANCH'`")",
    "if [[ `"`$FORCE_DEPLOY`" != 'true' ]] && [[ `"`$TARGET_MSG`" == *'[skip-deploy]'* || `"`$TARGET_MSG`" == *'[no-deploy]'* ]]; then",
    "  TARGET_SHORT=`$(run_ubuntu `"cd '`$REPO_DIR' && git log -1 --oneline '`$REMOTE/`$BRANCH'`")",
    "  echo `"==> Skipping deploy for `$TARGET_SHORT (commit message contains [skip-deploy] or [no-deploy]; pass -Force to override)`"",
    "  exit 0",
    "fi",
    "echo `"==> Resetting `$BRANCH to `$REMOTE/`$BRANCH...`"",
    "run_ubuntu `"cd '`$REPO_DIR' && git checkout -B '`$BRANCH' '`$REMOTE/`$BRANCH' && git reset --hard '`$REMOTE/`$BRANCH'`"",
    "AFTER_COMMIT=`$(run_ubuntu `"cd '`$REPO_DIR' && git log -1 --oneline`")",
    "echo `"    Deployed HEAD: `$AFTER_COMMIT`"",
    "echo '==> Syncing dependencies with uv...'",
    "run_ubuntu `"cd '`$REPO_DIR' && '`$UV_BIN' sync --frozen`"",
    "if [[ `"`$SKIP_MIGRATIONS`" != 'true' ]]; then",
    "  echo '==> Verifying DATABASE_URL_UNPOOLED and applying Alembic migrations...'",
    "  run_ubuntu `"cd '`$REPO_DIR' && ENV=production AWS_REGION='`$AWS_REGION' '`$UV_BIN' run python -c 'from app.core.config import settings; u = settings.DATABASE_URL_UNPOOLED; assert u, \`"DATABASE_URL_UNPOOLED is empty\`"; print(\`"    Unpooled DB target:\`", u.split(\`"@\`")[-1])'`"",
    "  run_ubuntu `"cd '`$REPO_DIR' && ENV=production AWS_REGION='`$AWS_REGION' '`$UV_BIN' run alembic upgrade head`"",
    "else",
    "  echo '==> Skipping database migrations (-SkipMigrations)'",
    "fi",
    "echo '==> Seeding missing baseline pricing catalog rows...'",
    "run_ubuntu `"cd '`$REPO_DIR' && ENV=production AWS_REGION='`$AWS_REGION' '`$UV_BIN' run python -m app.scripts.seed_pricing`"",
    "echo '==> Restarting circulex-api and circulex-worker...'",
    "systemctl restart circulex-api circulex-worker",
    "echo '==> Service status:'",
    "systemctl --no-pager --lines=5 status circulex-api circulex-worker",
    "echo `"==> Checking health at `$HEALTH_URL...`"",
    "HEALTH_OK='false'",
    "HTTP_CODE=''",
    "for _ in `$(seq 1 15); do",
    "  HTTP_CODE=`$(curl -s -o /dev/null -w '%{http_code}' `"`$HEALTH_URL`" || true)",
    "  if [[ `"`$HTTP_CODE`" == '200' ]]; then HEALTH_OK='true'; break; fi",
    "  sleep 1",
    "done",
    "if [[ `"`$HEALTH_OK`" != 'true' ]]; then",
    "  echo `"ERROR: Health check failed at `$HEALTH_URL (last HTTP status: `${HTTP_CODE:-none})`"",
    "  exit 1",
    "fi",
    "echo `"==> Deploy complete (`$BEFORE_COMMIT -> `$AFTER_COMMIT), health HTTP 200`""
)

$payload = @{
    InstanceIds  = @($InstanceId)
    DocumentName = "AWS-RunShellScript"
    Comment      = "Deploy circulex-backend ($Remote/$Branch)"
    Parameters   = @{
        commands = $remoteCommands
    }
} | ConvertTo-Json -Depth 5

$tmpFile = [System.IO.Path]::GetTempFileName()
try {
    $utf8NoBom = New-Object System.Text.UTF8Encoding $false
    [System.IO.File]::WriteAllText($tmpFile, $payload, $utf8NoBom)

    Write-Host "==> Sending SSM deploy command to $InstanceId ($Remote/$Branch)..."
    $commandId = aws ssm send-command `
        --region $Region `
        --cli-input-json "file://$tmpFile" `
        --query "Command.CommandId" `
        --output text

    if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($commandId)) {
        throw "Failed to send SSM command."
    }

    Write-Host "    CommandId: $commandId"
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    $terminalStates = @("Success", "Failed", "TimedOut", "Cancelled", "DeliveryTimedOut", "Undeliverable", "Terminated")
    $invocation = $null

    while ((Get-Date) -lt $deadline) {
        Start-Sleep -Seconds 2
        $prevErrorAction = $ErrorActionPreference
        try {
            $ErrorActionPreference = "Continue"
            $raw = & aws ssm get-command-invocation `
                --region $Region `
                --command-id $commandId `
                --instance-id $InstanceId `
                --output json 2>$null
            $pollExit = $LASTEXITCODE
        }
        finally {
            $ErrorActionPreference = $prevErrorAction
        }

        $rawText = if ($null -ne $raw) { ($raw -join "`n") } else { "" }
        if ($pollExit -eq 0 -and -not [string]::IsNullOrWhiteSpace($rawText)) {
            $invocation = $rawText | ConvertFrom-Json
            if ($terminalStates -contains $invocation.Status) {
                break
            }
        }
    }

    if ($null -eq $invocation -or -not ($terminalStates -contains $invocation.Status)) {
        throw "Timed out waiting for SSM command $commandId after $TimeoutSeconds seconds."
    }

    if (-not [string]::IsNullOrWhiteSpace($invocation.StandardOutputContent)) {
        Write-Host ""
        Write-Host $invocation.StandardOutputContent
    }
    if (-not [string]::IsNullOrWhiteSpace($invocation.StandardErrorContent)) {
        Write-Warning $invocation.StandardErrorContent
    }

    if ($invocation.Status -ne "Success" -or $invocation.ResponseCode -ne 0) {
        throw "Deployment failed with SSM status '$($invocation.Status)' and exit code $($invocation.ResponseCode)."
    }
}
finally {
    if (Test-Path $tmpFile) {
        Remove-Item $tmpFile -Force -ErrorAction SilentlyContinue
    }
}
