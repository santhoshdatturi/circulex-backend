<#
.SYNOPSIS
Rolls back circulex-backend on the circulex-backend-prod EC2 instance via AWS SSM.

.DESCRIPTION
Resolves the immediate previous commit (HEAD~1 by default) on /opt/circulex/circulex-backend,
downgrades any Alembic migrations introduced after the target commit using DATABASE_URL_UNPOOLED
(when not skipped), hard-resets the repository to the target commit, re-syncs dependencies with uv,
restarts circulex-api and circulex-worker, verifies systemd status, and checks /health.

.PARAMETER InstanceId
Target EC2 instance ID. Defaults to i-0333fd079f9226ecb (circulex-backend-prod).

.PARAMETER Region
AWS region of the EC2 instance and production Secrets/SSM config. Defaults to ap-south-2.

.PARAMETER Commit
Git commit hash or ref to roll back to. Defaults to HEAD~1 (immediate last commit).
Aliases: -Target, -CommitHash. Supports positional argument at index 0.

.PARAMETER RepoDir
Repository path on the EC2 instance. Defaults to /opt/circulex/circulex-backend.

.PARAMETER SkipMigrations
Skip running `uv run alembic downgrade` before resetting git state.

.PARAMETER DryRun
Check current HEAD, target commit, migration diff, unpooled DB target, and service status without modifying state.

.PARAMETER TimeoutSeconds
Maximum seconds to wait for the SSM command to finish. Defaults to 180.

.EXAMPLE
.\scripts\rollback.ps1

.EXAMPLE
.\scripts\rollback.ps1 -DryRun

.EXAMPLE
.\scripts\rollback.ps1 -Commit 4bf8c40 -SkipMigrations

.EXAMPLE
.\scripts\rollback.ps1 4bf8c40
#>

[CmdletBinding()]
param(
    [Parameter(Position = 0)]
    [Alias("Target", "CommitHash")]
    [string]$Commit = "HEAD~1",
    [string]$InstanceId = "i-0333fd079f9226ecb",
    [string]$Region = "ap-south-2",
    [string]$RepoDir = "/opt/circulex/circulex-backend",
    [switch]$SkipMigrations,
    [switch]$DryRun,
    [int]$TimeoutSeconds = 180
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if (-not (Get-Command aws -ErrorAction SilentlyContinue)) {
    throw "AWS CLI ('aws') was not found in PATH."
}

$rollbackScriptPath = Join-Path $PSScriptRoot "rollback.sh"
if (-not (Test-Path $rollbackScriptPath)) {
    throw "Could not find rollback script at '$rollbackScriptPath'."
}

function ConvertTo-BashSingleQuoted {
    param([string]$Value)
    return "'" + ($Value -replace "'", "'\\''") + "'"
}

$skipMigrationsFlag = if ($SkipMigrations.IsPresent) { "true" } else { "false" }
$dryRunFlag = if ($DryRun.IsPresent) { "true" } else { "false" }

$rawScript = (Get-Content -Path $rollbackScriptPath -Raw) -replace "`r`n", "`n"
$scriptLines = $rawScript -split "`n"
$envHeader = @(
    "#!/usr/bin/env bash",
    ("export REPO_DIR=" + (ConvertTo-BashSingleQuoted $RepoDir)),
    ("export AWS_REGION=" + (ConvertTo-BashSingleQuoted $Region)),
    ("export TARGET_REF=" + (ConvertTo-BashSingleQuoted $Commit)),
    ("export SKIP_MIGRATIONS=" + (ConvertTo-BashSingleQuoted $skipMigrationsFlag)),
    ("export DRY_RUN=" + (ConvertTo-BashSingleQuoted $dryRunFlag))
)
$remoteCommands = $envHeader + ($scriptLines | Select-Object -Skip 1)

$payload = @{
    InstanceIds  = @($InstanceId)
    DocumentName = "AWS-RunShellScript"
    Comment      = "Rollback circulex-backend ($Commit)"
    Parameters   = @{
        commands = $remoteCommands
    }
} | ConvertTo-Json -Depth 5

$tmpFile = [System.IO.Path]::GetTempFileName()
try {
    $utf8NoBom = New-Object System.Text.UTF8Encoding $false
    [System.IO.File]::WriteAllText($tmpFile, $payload, $utf8NoBom)

    Write-Host "==> Sending SSM rollback command to $InstanceId (commit=$Commit)..."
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
        Start-Sleep -Seconds 1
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
        throw "Rollback failed with SSM status '$($invocation.Status)' and exit code $($invocation.ResponseCode)."
    }
}
finally {
    if (Test-Path $tmpFile) {
        Remove-Item $tmpFile -Force -ErrorAction SilentlyContinue
    }
}
