@echo off
setlocal
title Offline-First Mesh Messenger
cd /d "%~dp0"

echo =====================================================
echo       OFFLINE-FIRST MESH MESSENGER
echo       Store - Carry - Forward
echo =====================================================
echo.

if not exist "venv\Scripts\python.exe" (
    echo Creating Python virtual environment...
    py -3 -m venv venv
    if errorlevel 1 (
        python -m venv venv
    )
)

if not exist "venv\Scripts\python.exe" (
    echo ERROR: Python was not found. Install Python 3.10 or newer.
    pause
    exit /b 1
)

call "venv\Scripts\activate.bat"

echo Installing/checking required packages...
python -m pip install -r requirements.txt
if errorlevel 1 (
    echo ERROR: Could not install Flask. Check your Python installation.
    pause
    exit /b 1
)

echo.
echo Starting the messenger...
echo Keep this window open while using the application.
echo Local URL: http://127.0.0.1:5000
echo LAN URL:   http://THIS-LAPTOP-IP:5000
echo.
python app.py

echo.
echo Messenger stopped.
pause
endlocal
