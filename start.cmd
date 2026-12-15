@echo off
chcp 65001 >nul
title MoonGate - MoonBit365 OpenAI Gateway
cd /d "%~dp0"
if not defined PYTHON (
  if exist "D:\anaconda3\python.exe" (set "PYTHON=D:\anaconda3\python.exe") else (set "PYTHON=python")
)
"%PYTHON%" "%~dp0moonbit365_proxy.py" --port 18080 --data-dir "%~dp0data" %*
pause
