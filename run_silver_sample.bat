@echo off
setlocal
rem Compatibility wrapper; CLI defaults to dry-run. Supply --source and a date selector.
rem Example: run_silver_sample.bat --source all --date 2026-12-14 --dry-run
docker compose --profile silver run --rm spark-app %* --env sample
exit /b %errorlevel%
