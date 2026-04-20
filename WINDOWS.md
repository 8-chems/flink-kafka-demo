# Windows Setup Guide

## Prerequisites

### 1. Docker Desktop for Windows
Download and install from https://www.docker.com/products/docker-desktop/

During install, make sure **"Use WSL 2 based engine"** is checked (it's the default).
After install, open Docker Desktop and wait for it to say "Engine running".

Verify in a terminal:
```
docker --version
docker compose version
```

### 2. That's it — no Python needed locally
Everything runs inside Docker containers. You don't need Python, Java, or Kafka installed on your machine.

---

## Running the project

Open **Command Prompt** or **PowerShell** in the project folder:

```bat
cd flink-kafka-demo

REM Start everything
scripts\dev.bat up

REM Watch logs
scripts\dev.bat logs

REM Watch one service
scripts\dev.bat logs producer

REM List Kafka topics
scripts\dev.bat topics

REM Peek at raw sensor events
scripts\dev.bat consume sensor-raw

REM Peek at alerts
scripts\dev.bat consume sensor-alerts

REM Stop (keeps data volumes)
scripts\dev.bat down

REM Full reset
scripts\dev.bat reset
```

Or use `docker compose` directly:

```bat
docker compose up -d --build
docker compose logs -f
docker compose down
```

---

## Open in your browser

| URL | What you see |
|-----|-------------|
| http://localhost:8501 | Streamlit dashboard — live charts |
| http://localhost:8080 | Kafka UI — browse topics & messages |
| http://localhost:8081 | Flink Web UI — jobs & metrics |

---

## Running the tests locally (optional)

If you want to run tests on your machine instead of inside Docker:

```bat
pip install pytest ruff
pytest tests\ -v
```

Or with Python Launcher:
```bat
py -m pytest tests\ -v
```

---

## Common issues on Windows

### "docker compose" not found
Older Docker installs use `docker-compose` (with a hyphen). Either update Docker Desktop, or replace `docker compose` with `docker-compose` in `scripts\dev.bat`.

### Port already in use
If something is already using port 8080, 8081, 8501, or 9092, edit `docker-compose.yml` and change the left side of the port mapping. For example, change `"8080:8080"` to `"9080:8080"` and then open http://localhost:9080 instead.

### Flink job takes a long time to start
The `flink-job` container downloads the Kafka SQL connector JAR (~15 MB) during `docker build`. This only happens once — subsequent starts are instant.

### WSL 2 kernel update required
If Docker Desktop shows this error on first launch, follow the link it provides to download the WSL 2 kernel update package from Microsoft, run it, then restart Docker Desktop.

### Line endings (CRLF vs LF)
The `.sh` scripts use Unix line endings. This only matters if you're editing them in Notepad — use VS Code or Notepad++ instead, which handle both. The `.bat` script uses Windows line endings and will work fine natively.
