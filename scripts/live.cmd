@echo off
setlocal
set "BLR_TITLE="
if /i "%~2"=="kafka" set "BLR_TITLE=1 - Kafka"
if /i "%~2"=="monitor" set "BLR_TITLE=2 - Monitor and reconciliation"
if /i "%~2"=="spark" set "BLR_TITLE=3 - Spark Structured Streaming"
if /i "%~2"=="manual" set "BLR_TITLE=4 - Manual input only"
if /i "%~2"=="nifi" set "BLR_TITLE=5 - NiFi and HAProxy"
if /i "%~2"=="dashboard" set "BLR_TITLE=6 - Streamlit"
if defined BLR_TITLE title BLR %BLR_TITLE%
wsl.exe -d Ubuntu-24.04 --cd "%~dp0.." -- python3 -B scripts/live_demo.py %*
exit /b %errorlevel%
