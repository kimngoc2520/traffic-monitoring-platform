
@echo off
setlocal

echo ==========================================
echo SILVER PIPELINE - SAMPLE DATA
echo ==========================================

echo.
echo [1/2] Processing TOMTOM...

for %%D in (
    2026-12-13
    2026-12-14
    2026-12-15
    2026-12-16
    2026-12-17
    2026-12-18
    2026-12-19
    2026-12-20
    2026-12-21
    2026-12-22
) do (
    echo.
    echo Processing TOMTOM %%D
    docker compose run --rm spark-app --source tomtom --date %%D

    if errorlevel 1 (
        echo ERROR: TOMTOM %%D failed.
        exit /b 1
    )
)

echo.
echo [2/2] Processing WEATHER...

for %%D in (
    2026-12-13
    2026-12-14
    2026-12-15
    2026-12-16
    2026-12-17
    2026-12-18
    2026-12-19
    2026-12-20
    2026-12-21
    2026-12-22
) do (
    echo.
    echo Processing WEATHER %%D
    docker compose run --rm spark-app --source weather --date %%D

    if errorlevel 1 (
        echo ERROR: WEATHER %%D failed.
        exit /b 1
    )
)

echo.
echo ==========================================
echo ALL SILVER PARTITIONS PROCESSED
echo ==========================================

endlocal
