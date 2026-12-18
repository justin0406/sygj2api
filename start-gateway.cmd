@echo off
REM One-command launcher: AgentHub (CDP 9222) -> sygj2api (8787).
REM Reuses the existing scripts; safe to run when the gateway is already up.
setlocal
set "DIR=%~dp0"
if "%DIR:~-1%"=="\" set "DIR=%DIR:~0,-1%"

REM Already healthy? start-sygj2api.cmd refuses a second instance, so exit early.
powershell -NoProfile -Command "try { $r=Invoke-WebRequest -UseBasicParsing -TimeoutSec 2 http://127.0.0.1:8787/health; if ($r.StatusCode -ge 200) { exit 0 } else { exit 1 } } catch { exit 1 }" >nul 2>&1
if not errorlevel 1 (
  echo sygj2api already running: http://127.0.0.1:8787
  exit /b 0
)

echo [1/3] Starting AgentHub with CDP ...
call "%DIR%\start-agent-hub.cmd"
if errorlevel 1 (
  echo [ERROR] AgentHub is running WITHOUT CDP. Close it via GUI, then retry.
  exit /b 1
)

REM Cold start takes 15-20s; the CDP argument can be lost if another instance
REM is already running, so verify the port instead of trusting the launch.
echo [2/3] Waiting for CDP on 127.0.0.1:9222 ...
set "CDP_OK="
for /L %%i in (1,1,60) do (
  if not defined CDP_OK (
    powershell -NoProfile -Command "try { (New-Object Net.Sockets.TcpClient).Connect('127.0.0.1',9222); exit 0 } catch { exit 1 }" >nul 2>&1
    if not errorlevel 1 set "CDP_OK=1"
  )
  if not defined CDP_OK powershell -NoProfile -Command "Start-Sleep -Milliseconds 500" >nul 2>&1
)
if not defined CDP_OK (
  echo [ERROR] 9222 not listening. AgentHub may be running without the CDP argument.
  echo         Exit AgentHub via GUI, then run this script again.
  exit /b 2
)

echo [3/3] Starting sygj2api ...
call "%DIR%\start-sygj2api.cmd"
if errorlevel 1 (
  echo [ERROR] sygj2api did not become healthy. Check %DIR%\server.err.log
  exit /b 3
)

echo.
echo Ready: http://127.0.0.1:8787
echo Stop:  stop-sygj2api.cmd
