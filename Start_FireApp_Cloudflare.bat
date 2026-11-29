@echo off
setlocal EnableExtensions
title FireApp National Live Dashboard + Cloudflare Tunnel
cd /d "%~dp0"

REM ===== OPTIONAL: restrict to specific departments (drustvoID, comma separated).
REM ===== Leave empty to watch the WHOLE COUNTRY (~1050 departments).
set "DEPTS="

REM ===== OPTIONAL: cap departments for a lighter run (0 = all)
set "LIMIT=0"

REM ===== HTTP port
set "PORT=8080"

REM ---- locate Python 3 ----
set "PY="
where py >nul 2>&1 && set "PY=py -3"
if not defined PY (
  where python >nul 2>&1 && set "PY=python"
)
if not defined PY (
  echo [ERROR] Python 3 was not found on this PC.
  echo Install it from https://www.python.org/downloads/  ^(tick "Add python.exe to PATH"^)
  start "" "https://www.python.org/downloads/"
  pause
  exit /b 1
)

REM ---- locate the national department list ----
set "LIST=%~dp0depts_all.csv"
if not exist "%LIST%" set "LIST=%~dp0recon\depts_all.csv"
if not exist "%LIST%" (
  echo [ERROR] depts_all.csv was not found next to this .bat.
  pause
  exit /b 1
)

REM ---- locate or download cloudflared ----
set "CF="
if exist "%~dp0cloudflared.exe" set "CF=%~dp0cloudflared.exe"
if not defined CF (
  where cloudflared >nul 2>&1 && set "CF=cloudflared"
)
if not defined CF (
  echo cloudflared.exe not found. Downloading latest Windows release...
  powershell -NoProfile -ExecutionPolicy Bypass -Command "try { [Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12; Invoke-WebRequest -Uri 'https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-windows-amd64.exe' -OutFile '%~dp0cloudflared.exe' } catch { exit 1 }"
  if exist "%~dp0cloudflared.exe" (
    set "CF=%~dp0cloudflared.exe"
    echo Downloaded cloudflared.exe successfully.
  ) else (
    echo [ERROR] Failed to download cloudflared.exe automatically.
    echo Download it manually from: https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/downloads/
    pause
    exit /b 1
  )
)

set "EXTRA="
if not "%DEPTS%"=="" set "EXTRA=--depts %DEPTS%"
if not "%LIMIT%"=="0" set "EXTRA=%EXTRA% --limit %LIMIT%"

echo Starting FireApp live server on http://127.0.0.1:%PORT% ...
start "FireApp live server" cmd /k %PY% "%~dp0livemap.py" --list "%LIST%" --port %PORT% %EXTRA%
timeout /t 3 /nobreak >nul
start "" "http://127.0.0.1:%PORT%"

echo.
echo ==================================================================
echo  Local Dashboard : http://127.0.0.1:%PORT%
echo  Public Tunnel   : Starting Cloudflare Quick Tunnel below...
echo  Look for the https://*.trycloudflare.com URL in the output!
echo  To STOP: press Ctrl+C here and close the "FireApp live server" window.
echo ==================================================================
echo.
"%CF%" tunnel --url http://127.0.0.1:%PORT%
endlocal
exit /b 0
