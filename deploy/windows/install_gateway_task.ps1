<#
.SYNOPSIS
    Install qmt-gateway-web as a resident Windows Scheduled Task (zero NSSM; doc/strategy-runtime.md §3).

.DESCRIPTION
    Mode A (default, recommended): `Register-ScheduledTask -AtLogOn` with `Interactive` principal
    runs qmt-gateway-web in the interactive desktop session of the big-QMT user so npipe:// DACLs
    match naturally and Ctrl+C triggers graceful D20 shutdown.
    Mode B (`-Mode Startup`): `Register-ScheduledTask -AtStartup` starts before desktop logon
    (note: `Stop-ScheduledTask` is equivalent to force-kill; rely on WAL + Windows Job Objects).

    BOTH modes explicitly set `-WorkingDirectory` (so `strategies/` resolves cleanly instead of
    defaulting to System32), `ExecutionTimeLimit = [TimeSpan]::Zero` (disabling the 72-hour default
    Task Scheduler kill), and disable battery start/stop restrictions.

.EXAMPLE
    .\deploy\windows\install_gateway_task.ps1 `
        -ExePath "C:\qgw\.venv\Scripts\qmt-gateway-web.exe" `
        -ConfigPath "C:\qgw\gateway.yaml" `
        -WorkingDirectory "C:\qgw" `
        -Port 8780
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$ExePath,

    [Parameter(Mandatory = $true)]
    [string]$ConfigPath,

    [string]$WorkingDirectory = "",
    [string]$TaskName = "qmt-gateway-web",
    [string]$RunAsUser = "$env:USERDOMAIN\$env:USERNAME",
    [string]$BindHost = "127.0.0.1",
    [int]$Port = 8780,

    [ValidateSet("OnLogon", "Startup")]
    [string]$Mode = "OnLogon"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if (-not (Test-Path -LiteralPath $ExePath)) {
    throw "qmt-gateway-web executable not found: $ExePath"
}
if (-not (Test-Path -LiteralPath $ConfigPath)) {
    throw "gateway.yaml config file not found: $ConfigPath"
}

if ([string]::IsNullOrWhiteSpace($WorkingDirectory)) {
    $WorkingDirectory = Split-Path -Parent (Resolve-Path -LiteralPath $ConfigPath).Path
}
if (-not (Test-Path -LiteralPath $WorkingDirectory -PathType Container)) {
    throw "WorkingDirectory not found or not a directory: $WorkingDirectory"
}

$webToken = [Environment]::GetEnvironmentVariable("QGW_WEB_TOKEN", "User")
if ([string]::IsNullOrWhiteSpace($webToken)) {
    $webToken = [Environment]::GetEnvironmentVariable("QGW_WEB_TOKEN", "Machine")
}
if ([string]::IsNullOrWhiteSpace($webToken) -or $webToken.Length -lt 32) {
    Write-Warning "QGW_WEB_TOKEN user/machine environment variable is missing or < 32 chars."
    Write-Warning 'Set it first with: [Environment]::SetEnvironmentVariable("QGW_WEB_TOKEN", "<32+ char secret>", "User")'
}

$argsLine = "-c `"$ConfigPath`" --host $BindHost --port $Port"
$action = New-ScheduledTaskAction `
    -Execute $ExePath `
    -Argument $argsLine `
    -WorkingDirectory $WorkingDirectory

# B11-02: Disable 72h ExecutionTimeLimit and battery start/stop restrictions on BOTH Mode A and Mode B!
$settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -RestartCount 3 `
    -RestartInterval (New-TimeSpan -Minutes 1)

if ($Mode -eq "OnLogon") {
    Write-Host "Registering interactive logon task '$TaskName' (Mode A: -AtLogOn + Interactive, unlimited runtime, cwd=$WorkingDirectory)..."
    $trigger = New-ScheduledTaskTrigger -AtLogOn -User $RunAsUser
    $principal = New-ScheduledTaskPrincipal -UserId $RunAsUser -LogonType Interactive -RunLevel Limited
    Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Force | Out-Null
} else {
    Write-Host "Registering startup task '$TaskName' (Mode B: -AtStartup + S4U, unlimited runtime, cwd=$WorkingDirectory)..."
    $trigger = New-ScheduledTaskTrigger -AtStartup
    $principal = New-ScheduledTaskPrincipal -UserId $RunAsUser -LogonType S4U -RunLevel Limited
    Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Force | Out-Null
}

Write-Host ""
Write-Host "Task '$TaskName' installed successfully (zero NSSM)."
Write-Host "Planned shutdown procedure (doc/strategy-runtime.md §3):"
Write-Host "  1. Open Web Workbench (/strategies) and click 'STOP-ALL'."
Write-Host "  2. Wait until the shutdown badge at the top of the page turns green (zero open orders/cancel jobs)."
Write-Host "  3. Press Ctrl+C in the qmt-gateway-web console window for graceful D20 shutdown."
