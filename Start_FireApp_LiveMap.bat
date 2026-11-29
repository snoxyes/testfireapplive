@echo off
setlocal EnableExtensions
title FireApp National Live Dashboard
cd /d "%~dp0"

REM ===== OPTIONAL: restrict to specific departments (drustvoID, comma separated).
REM ===== Leave empty to watch the WHOLE COUNTRY (~1050 departments).
set "DEPTS="
REM Example: set "DEPTS=1895,2597,2083"

REM ===== OPTIONAL: cap departments for a lighter run (0 = all)
set "LIMIT=0"

REM ===== HTTP port and browser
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

set "EXTRA="
if not "%DEPTS%"=="" set "EXTRA=--depts %DEPTS%"
if not "%LIMIT%"=="0" set "EXTRA=%EXTRA% --limit %LIMIT%"

echo Starting national live dashboard (whole country)...
start "FireApp live server" cmd /k %PY% "%~dp0livemap.py" --list "%LIST%" --port %PORT% %EXTRA%
timeout /t 3 /nobreak >nul
start "" "http://127.0.0.1:%PORT%"

echo.
echo ==================================================================
echo  Dashboard:  http://127.0.0.1:%PORT%
echo  Keep the "FireApp live server" window open while using it.
echo  To STOP: close that server window (or press Ctrl+C in it).
echo ==================================================================
echo.
timeout /t 8 /nobreak >nul
endlocal
exit /b 0
