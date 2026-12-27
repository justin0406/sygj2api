@echo off
REM Start sygj2api in a detached window, logs to server.log / server.err.log.
REM Requires: AgentHub running with --remote-debugging-port=9222 (see start-agent-hub.cmd).
setlocal
REM Path source of truth: script directory. NODE can be overridden via SYGJ_NODE.
REM Set a default unconditionally first, so a caller-injected empty variable cannot blank FilePath.
set "SYGJ_NODE_DEFAULT=%USERPROFILE%\AppData\Local\pi-node\current\node.exe"
set "NODE_EXE=%SYGJ_NODE_DEFAULT%"
if defined SYGJ_NODE if not "%SYGJ_NODE%"=="" set "NODE_EXE=%SYGJ_NODE%"
set "DIR=%~dp0"
if "%DIR:~-1%"=="\" set "DIR=%DIR:~0,-1%"
REM Default workdir: keep automated sessions in the project dir to avoid permission prompts.
REM An explicit work_dir in the request takes precedence; empty falls back to AgentHub global config.
set "SYGJ_WORKDIR=%DIR%"
REM Auto-answer upstream questions so unattended turns never block on userQuestion.
REM [AUTO-1/2] Unattended default. Remove this line to disable auto-answer.
set "SYGJ_AUTO_ANSWER=Continue with your best judgment."
cd /d "%DIR%"

echo ============================================================
echo [WARNING] UNATTENDED MODE - this script starts the gateway
echo   with --auto-approve (ALL permission requests are granted
echo   automatically) and SYGJ_AUTO_ANSWER (upstream questions are
echo   answered automatically). Intended for unattended automation.
echo   server.mjs itself defaults to BOTH OFF; only this script
echo   (and start-gateway.cmd, which calls it) turns them on.
echo   To disable: start manually without them --
echo     node server.mjs --port 8787
echo   or edit this script: delete the line marked [AUTO-1/2] and
echo   remove '--auto-approve' from ArgumentList marked [AUTO-2/2].
echo   Verify at runtime: GET /sygj/status shows "auto_approve" (with token if set).
echo ============================================================

REM Single-instance guard: a running instance already owns port 8787 and server.pid.
REM Starting a second one would fail with EADDRINUSE and overwrite server.pid,
REM leaving the live process unmanageable by stop-sygj2api.cmd.
if exist "%DIR%\server.pid" (
  REM Read/validate server.pid inside PowerShell via env var: never splice file content into a command string.
  set "SYGJ_PIDFILE=%DIR%\server.pid"
  powershell -NoProfile -Command "$raw = Get-Content -LiteralPath $env:SYGJ_PIDFILE -Raw -ErrorAction SilentlyContinue; $t = if ($null -eq $raw) { '' } else { $raw.Trim() }; if ($t -notmatch '^[0-9]{1,7}$') { exit 2 }; if (Get-Process -Id ([int]$t) -ErrorAction SilentlyContinue) { exit 0 } else { exit 1 }" >nul 2>&1
  if not errorlevel 1 (
    echo sygj2api already running. Run stop-sygj2api.cmd first.
    exit /b 1
  )
  REM Stale or invalid pid file (process gone/unparsable): remove it before writing a fresh one.
  del "%DIR%\server.pid" >nul 2>&1
)

echo Starting sygj2api on http://127.0.0.1:8787 ...
REM [AUTO-2/2] Unattended default: '--auto-approve' in ArgumentList. Remove it to disable auto-grant.
powershell -NoProfile -ExecutionPolicy Bypass -Command "$p = Start-Process -FilePath '%NODE_EXE%' -ArgumentList 'server.mjs','--port','8787','--auto-approve' -WorkingDirectory '%DIR%' -RedirectStandardOutput '%DIR%\server.log' -RedirectStandardError '%DIR%\server.err.log' -WindowStyle Hidden -PassThru; $p.Id | Out-File -Encoding ascii '%DIR%\server.pid'"

REM Wait for the health endpoint before declaring success: a process that dies on
REM EADDRINUSE would otherwise still leave a fresh (dead) PID behind.
powershell -NoProfile -ExecutionPolicy Bypass -Command "$ok=$false; for ($i=0; $i -lt 40; $i++) { try { $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 2 http://127.0.0.1:8787/health; if ($r.StatusCode -ge 200) { $ok=$true; break } } catch {}; Start-Sleep -Milliseconds 250 }; if ($ok) { exit 0 } else { exit 1 }"
if errorlevel 1 (
  echo WARNING: sygj2api did not answer /health in time. Check server.err.log
  exit /b 2
)

echo Logs: %DIR%\server.log  /  %DIR%\server.err.log
echo Health: curl http://127.0.0.1:8787/health
echo Stop:  stop-sygj2api.cmd
