@echo off
REM Runs the test harness.  Usage:  scripts\harness.cmd <mode> [--harness.x=y ...]
REM   modes: validate | provision | samples | load | cleanup
REM Examples:
REM   scripts\harness.cmd validate
REM   scripts\harness.cmd samples
REM   scripts\harness.cmd load --harness.load.rate=1000 --harness.load.duration=60s
setlocal
cd /d "%~dp0\.."
set MODE=%1
if "%MODE%"=="" set MODE=load
shift
set ARGS=
:loop
if "%~1"=="" goto run
set ARGS=%ARGS% %1
shift
goto loop
:run
java %JAVA_OPTS% -jar payload-filter-test-harness\target\payload-filter-test-harness-1.0.0-SNAPSHOT.jar --harness.mode=%MODE% %ARGS%
endlocal
