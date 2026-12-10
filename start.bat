@echo off
title ReleaseRelay
cd /d "%~dp0"
echo Starting ReleaseRelay (the dashboard opens in your browser) ...
".venv\Scripts\python.exe" run.py
pause
