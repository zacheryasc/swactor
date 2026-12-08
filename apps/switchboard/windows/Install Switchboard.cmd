@echo off
"%~dp0switchboard.exe" install-service
if errorlevel 1 pause
