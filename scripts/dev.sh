#!/usr/bin/env bash
# scripts/dev.sh  –  Developer convenience wrapper
#
# Usage:
#   ./scripts/dev.sh up        – Start the full stack
#   ./scripts/dev.sh down      – Tear it down (keeps volumes)
#   ./scripts/dev.sh reset     – Tear down AND delete all volumes
#   ./scripts/dev.sh logs      – Tail logs for all services
#   ./scripts/dev.sh topics    – List Kafka topics
#   ./scripts/dev.sh consume <topic>  – Print messages from a topic
#   ./scripts/dev.sh test      – Run unit tests locally

set -euo pipefail
COMPOSE="docker compose"

case "${1:-help}" in

  up)
    echo "🚀  Starting stack…"
    $COMPOSE up -d --build
    echo ""
    echo "  Kafka UI   → http://localhost:8080"
    echo "  Flink UI   → http://localhost:8081"
    echo "  Dashboard  → http://localhost:8501"
    ;;

  down)
    echo "🛑  Stopping stack (volumes preserved)…"
    $COMPOSE down
    ;;

  reset)
    echo "💥  Resetting stack (ALL volumes deleted)…"
    $COMPOSE down -v
    ;;

  logs)
    $COMPOSE logs -f "${2:-}"
    ;;

  topics)
    echo "📋  Kafka topics:"
    $COMPOSE exec kafka \
      kafka-topics --bootstrap-server localhost:9092 --list
    ;;

  consume)
    TOPIC="${2:?Usage: dev.sh consume <topic>}"
    echo "📥  Consuming from ${TOPIC} (Ctrl-C to stop)…"
    $COMPOSE exec kafka \
      kafka-console-consumer \
        --bootstrap-server localhost:9092 \
        --topic "${TOPIC}" \
        --from-beginning
    ;;

  test)
    echo "🧪  Running unit tests…"
    pip install -q pytest ruff
    ruff check kafka/ dashboard/ flink/jobs/
    pytest tests/ -v
    ;;

  help|*)
    echo "Usage: ./scripts/dev.sh {up|down|reset|logs|topics|consume <topic>|test}"
    ;;
esac
