param(
    [string]$ServiceName = "qmt-gateway",
    [string]$GatewayDir = "C:\qgw\gateway",
    [string]$ConfigPath = "C:\qgw\gateway\gateway.yaml",
    [string[]]$EnvExtra = @()
)

$PythonExe = Join-Path $GatewayDir ".venv\Scripts\python.exe"
$LogsDir = Join-Path $GatewayDir "logs"
New-Item -ItemType Directory -Force -Path $LogsDir | Out-Null

nssm install $ServiceName $PythonExe "-m qmt_gateway -c `"$ConfigPath`""
nssm set $ServiceName AppDirectory $GatewayDir
if ($EnvExtra.Count -gt 0) {
    nssm set $ServiceName AppEnvironmentExtra @EnvExtra
}
nssm set $ServiceName AppStdout (Join-Path $LogsDir "stdout.log")
nssm set $ServiceName AppStderr (Join-Path $LogsDir "stderr.log")
nssm set $ServiceName AppRotateFiles 1
nssm set $ServiceName AppRotateBytes 52428800
nssm set $ServiceName AppStopMethodConsole 5000
nssm set $ServiceName AppExit Default Restart
nssm set $ServiceName AppRestartDelay 3000
nssm set $ServiceName Start SERVICE_AUTO_START
nssm start $ServiceName
