@echo off
rem Starts everything and opens the chat page. The first run installs into .venv and downloads the images.
rem Python packages, temporary files and the embedding model all stay in this folder.
setlocal
cd /d "%~dp0"
call :prepare %1 || (pause & exit /b 1)
echo Starting http://localhost:8000 - press Ctrl+C to stop it.
start "" /b cmd /c "timeout /t 8 /nobreak >nul & start http://localhost:8000"
.venv\Scripts\python -m kafka_ops.cli serve
echo.
echo The cluster is still running. Stop it with: docker compose down
pause
exit /b 0

:prepare
docker info >nul 2>&1 || (echo Start Docker Desktop first, then run this again. & exit /b 1)
if /i not "%~1"=="anyway" if /i not "%~d0"=="C:" if exist "%LOCALAPPDATA%\Docker\wsl\disk\docker_data.vhdx" (
  echo Docker keeps its images on C:. To move them, open Docker Desktop, Settings, Resources, Advanced,
  echo and change the disk image location to D:. To use C: as it is, run: start.bat anyway
  exit /b 1
)
if not exist .local\tmp mkdir .local\tmp
set "TEMP=%CD%\.local\tmp"
set "TMP=%CD%\.local\tmp"
set "HF_HOME=%CD%\.local\hf"
set "PIP_NO_CACHE_DIR=1"
set "PIP_DISABLE_PIP_VERSION_CHECK=1"
if not exist .venv\ready (
  echo Installing Python packages, about 250 MB...
  py -3.11 -m venv .venv || exit /b 1
  .venv\Scripts\python -m pip install -q -e ".[dev]" || exit /b 1
  echo done> .venv\ready
)
echo Starting the cluster...
docker compose up -d --wait || exit /b 1
.venv\Scripts\python -m kafka_ops.cli ready || exit /b 1
.venv\Scripts\python -m kafka_ops.cli index || exit /b 1
exit /b 0
