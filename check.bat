@echo off
rem Runs the tests, then injects 20 faults and counts the right answers. About 40 minutes. Run start.bat once first.
rem The numbers are saved in evals\results.json.
setlocal
cd /d "%~dp0"
set "REQUIRE_CLUSTER=1"
docker compose up -d --wait || (echo Start Docker Desktop first. & pause & exit /b 1)
.venv\Scripts\python -m kafka_ops.cli ready || (pause & exit /b 1)
.venv\Scripts\python -m pytest || (pause & exit /b 1)
.venv\Scripts\python -m kafka_ops.cli --model offline eval
pause
