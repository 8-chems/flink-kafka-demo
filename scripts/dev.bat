@echo off
REM scripts\dev.bat  -  Windows equivalent of dev.sh
REM Usage:
REM   dev up
REM   dev down
REM   dev reset
REM   dev logs [service]
REM   dev topics
REM   dev consume <topic>
REM   dev test

SET COMPOSE=docker compose

IF "%1"=="up" GOTO up
IF "%1"=="down" GOTO down
IF "%1"=="reset" GOTO reset
IF "%1"=="logs" GOTO logs
IF "%1"=="topics" GOTO topics
IF "%1"=="consume" GOTO consume
IF "%1"=="test" GOTO test
GOTO help

:up
echo Starting stack...
%COMPOSE% up -d --build
echo.
echo   Kafka UI   -^> http://localhost:8080
echo   Flink UI   -^> http://localhost:8081
echo   Dashboard  -^> http://localhost:8501
GOTO end

:down
echo Stopping stack (volumes preserved)...
%COMPOSE% down
GOTO end

:reset
echo Resetting stack (ALL volumes deleted)...
%COMPOSE% down -v
GOTO end

:logs
%COMPOSE% logs -f %2
GOTO end

:topics
echo Kafka topics:
%COMPOSE% exec kafka kafka-topics --bootstrap-server localhost:9092 --list
GOTO end

:consume
IF "%2"=="" (
  echo Usage: dev consume ^<topic^>
  GOTO end
)
echo Consuming from %2 (Ctrl-C to stop)...
%COMPOSE% exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic %2 --from-beginning
GOTO end

:test
echo Running unit tests...
pip install -q pytest ruff
ruff check kafka/ dashboard/ flink/jobs/
pytest tests/ -v
GOTO end

:help
echo Usage: dev.bat {up^|down^|reset^|logs^|topics^|consume ^<topic^>^|test}

:end
