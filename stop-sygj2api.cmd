@echo off
REM Stop only the sygj2api process recorded in server.pid (never kill all node processes).
setlocal
set "DIR=%~dp0"
if "%DIR:~-1%"=="\" set "DIR=%DIR:~0,-1%"
set "PIDFILE=%DIR%\server.pid"
if not exist "%PIDFILE%" (
  echo No server.pid found. Is sygj2api running?
  exit /b 1
)
set "SYGJ_PIDFILE=%PIDFILE%"
REM Read and validate server.pid inside PowerShell via env var: server.pid lives in a
REM user-writable directory, so its content must never be spliced into a PowerShell command string.
powershell -NoProfile -Command "$raw = Get-Content -LiteralPath $env:SYGJ_PIDFILE -Raw -ErrorAction SilentlyContinue; if ($null -eq $raw -or [string]::IsNullOrWhiteSpace($raw)) { exit 5 }; $t = $raw.Trim(); if ($t -notmatch '^[0-9]{1,7}$') { exit 2 }; $target = [int]$t; if ($target -le 0) { exit 2 }; $p = Get-CimInstance Win32_Process -Filter ('ProcessId=' + $target) -ErrorAction SilentlyContinue; if (-not $p) { Write-Host ('PID ' + $target + ' not running'); exit 3 }; if ($p.CommandLine -notmatch 'server\.mjs') { Write-Host ('PID ' + $target + ' is not sygj2api (' + $p.Name + '): ' + $p.CommandLine); exit 4 }; Stop-Process -Id $target; Write-Host ('Stopped sygj2api PID ' + $target)"
set "RC=%errorlevel%"
if "%RC%"=="5" (
  echo server.pid is empty.
  del "%PIDFILE%" >nul 2>&1
  exit /b 1
)
if "%RC%"=="2" (
  echo server.pid contains an invalid value.
  exit /b 1
)
if "%RC%"=="4" (
  echo Refusing to stop PID from server.pid: it does not look like sygj2api.
  exit /b 1
)
if "%RC%"=="0" del "%PIDFILE%" >nul 2>&1
exit /b 0
