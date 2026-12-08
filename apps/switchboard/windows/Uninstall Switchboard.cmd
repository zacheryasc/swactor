@echo off
"%~dp0switchboard.exe" uninstall-service
if errorlevel 1 pause
