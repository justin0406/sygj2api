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
set "PID="
set /p PID=<"%PIDFILE%"
if not defined PID (
  echo server.pid is empty.
  del "%PIDFILE%" >nul 2>&1
  exit /b 1
)
REM Reject anything that is not a plain decimal PID before it reaches PowerShell.
REM server.pid lives in a user-writable directory, so "1; Start-Process calc" must not execute.
powershell -NoProfile -Command "if ('%PID%' -notmatch '^[0-9]+$') { exit 2 }" >nul 2>&1
if errorlevel 1 (
  echo server.pid contains an invalid value: %PID%
  exit /b 1
)
REM Only kill the process if its command line actually runs this project's server.mjs
REM (guards against PID reuse after a crash).
powershell -NoProfile -Command "$p = Get-CimInstance Win32_Process -Filter ('ProcessId=' + %PID%) -ErrorAction SilentlyContinue; if (-not $p) { Write-Host ('PID %PID% not running'); exit 3 }; if ($p.CommandLine -notmatch 'server\.mjs') { Write-Host ('PID %PID% is not sygj2api (' + $p.Name + '): ' + $p.CommandLine); exit 4 }; Stop-Process -Id %PID%; Write-Host ('Stopped sygj2api PID ' + %PID%)"
set "RC=%errorlevel%"
if "%RC%"=="0" del "%PIDFILE%" >nul 2>&1
if "%RC%"=="4" (
  echo Refusing to stop PID %PID%: it does not look like sygj2api.
  exit /b 1
)
exit /b 0
