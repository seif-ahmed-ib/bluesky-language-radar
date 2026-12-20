@echo off
setlocal
if "%~1"=="" (
    echo Usage: blr prepare^|kafka^|monitor^|spark^|dashboard^|nifi^|manual^|chrome^|audit^|stop
    exit /b 2
)
if not "%~2"=="" (
    echo STOP Use one BLR command without arguments.
    exit /b 2
)
set "BLR_TITLE="
if /i "%~1"=="prepare" set "BLR_TITLE=2 - Monitoring and control"
if /i "%~1"=="kafka" set "BLR_TITLE=1 - Kafka"
if /i "%~1"=="monitor" set "BLR_TITLE=2 - Monitoring and control"
if /i "%~1"=="spark" set "BLR_TITLE=3 - Spark"
if /i "%~1"=="manual" set "BLR_TITLE=4 - Manual input"
if /i "%~1"=="nifi" set "BLR_TITLE=5 - NiFi and HAProxy"
if /i "%~1"=="dashboard" set "BLR_TITLE=6 - Dashboard"
if defined BLR_TITLE title BLR %BLR_TITLE%
wsl.exe -d Ubuntu-24.04 --cd "%~dp0." -- python3 -B scripts/blr.py "%~1"
if errorlevel 1 exit /b %errorlevel%
if /i not "%~1"=="prepare" exit /b 0
if defined BLR_NO_WINDOWS exit /b 0
start "BLR 1 - Kafka" /d "%~dp0." "%ComSpec%" /d /k "title BLR 1 - Kafka"
start "BLR 3 - Spark" /d "%~dp0." "%ComSpec%" /d /k "title BLR 3 - Spark"
start "BLR 4 - Manual input" /d "%~dp0." "%ComSpec%" /d /k "title BLR 4 - Manual input"
start "BLR 5 - NiFi and HAProxy" /d "%~dp0." "%ComSpec%" /d /k "title BLR 5 - NiFi and HAProxy"
start "BLR 6 - Dashboard" /d "%~dp0." "%ComSpec%" /d /k "title BLR 6 - Dashboard"
exit /b 0
