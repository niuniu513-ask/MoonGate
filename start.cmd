@echo off
setlocal
cd /d "%~dp0"
set "PYTHONW=pythonw"
if exist "D:\anaconda3\pythonw.exe" set "PYTHONW=D:\anaconda3\pythonw.exe"
start "" "%PYTHONW%" "%~dp0run-gateway.pyw"
endlocal
