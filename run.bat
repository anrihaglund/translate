@echo off
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0run.ps1" %*
rem Keep the window open on errors when started by double-click.
if errorlevel 1 pause
