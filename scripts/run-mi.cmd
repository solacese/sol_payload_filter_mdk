@echo off
REM Starts the Payload Filter Micro-Integration.
REM It must run from the project root so that Spring Boot picks up .\config\application.yml,
REM which imports .\config\solace-broker.yml and .\config\payload-filter-flows.yml.
REM Extra arguments are passed through, e.g.  scripts\run-mi.cmd --logging.level.payload-filter.decisions=DEBUG
setlocal
cd /d "%~dp0\.."
java %JAVA_OPTS% -jar payload-filter-micro-integration\target\payload-filter-micro-integration-1.0.0-SNAPSHOT.jar %*
endlocal
