@echo off
cd /d "%~dp0"
echo Starting ReleaseRelay on http://127.0.0.1:8745 ...
".venv\Scripts\python.exe" run.py
pause
