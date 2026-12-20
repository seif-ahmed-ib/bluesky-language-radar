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
wt.exe -w new new-tab -d "%~dp0." --title "1 - Kafka" --suppressApplicationTitle "%ComSpec%" /d ^
 ; new-tab -d "%~dp0." --title "2 - Monitoring" --suppressApplicationTitle "%ComSpec%" /d ^
 ; new-tab -d "%~dp0." --title "3 - Spark" --suppressApplicationTitle "%ComSpec%" /d ^
 ; new-tab -d "%~dp0." --title "4 - Manual Input" --suppressApplicationTitle "%ComSpec%" /d ^
 ; new-tab -d "%~dp0." --title "5 - NiFi and HAProxy" --suppressApplicationTitle "%ComSpec%" /d ^
 ; new-tab -d "%~dp0." --title "6 - Streamlit Dashboard" --suppressApplicationTitle "%ComSpec%" /d
exit /b %errorlevel%
