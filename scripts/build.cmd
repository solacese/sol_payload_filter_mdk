@echo off
REM Builds all modules (core library, micro-integration, test harness) and runs the unit tests.
REM Run from anywhere; the script switches to the project root.
setlocal
cd /d "%~dp0\.."
call mvn -B clean install %*
endlocal
