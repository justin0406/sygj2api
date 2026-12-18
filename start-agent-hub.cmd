@echo off
REM Start AgentHub (sheng yi guan jia) with Chrome DevTools Protocol enabled.
REM sygj2api needs http://127.0.0.1:9222 to drive the Electron renderer.
setlocal
REM Clear inherited Electron single-process flag, otherwise it starts in node mode
REM and fails with "bad option: --remote-debugging-port=9222".
set ELECTRON_RUN_AS_NODE=
set "PORT=9222"

REM Single-instance guard: if the port is already listening, skip launch to avoid
REM dropping the CDP argument on a second instance.
powershell -NoProfile -Command "try { (New-Object Net.Sockets.TcpClient).Connect('127.0.0.1',%PORT%); exit 0 } catch { exit 1 }" >nul 2>&1
if %errorlevel% EQU 0 (
  echo Port %PORT% already listening - AgentHub with CDP appears to be running. Skipping launch.
  exit /b 0
)

REM Port is free but an old instance may still be running without CDP: tell the user to exit it first.
tasklist /FI "IMAGENAME eq AgentHub.exe" 2>nul | find /I "AgentHub.exe" >nul
if %errorlevel% EQU 0 (
  echo AgentHub is running WITHOUT CDP on port %PORT%. Please exit it via GUI first, then run this script again.
  exit /b 2
)

set "EXE=D:\Program Files\AgentHub\AgentHub.exe"
echo Starting "%EXE%" --remote-debugging-port=%PORT% ...
powershell -NoProfile -ExecutionPolicy Bypass -Command "Start-Process -FilePath '%EXE%' -ArgumentList '--remote-debugging-port=%PORT%'"
echo Done. Wait a few seconds, then check: curl http://127.0.0.1:%PORT%/json/version
