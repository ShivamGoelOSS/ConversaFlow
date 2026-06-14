.PHONY: help up down logs ps clean reset shell-api shell-postgres kafka-topics

# Default target
help:
	@echo ""
	@echo "  ConversaFlow — Available Commands"
	@echo "  ─────────────────────────────────"
	@echo "  make up              Start all services"
	@echo "  make down            Stop all services"
	@echo "  make logs            Tail logs from all services"
	@echo "  make logs-api        Tail API service logs"
	@echo "  make logs-transcription  Tail transcription worker logs"
	@echo "  make logs-analysis   Tail analysis worker logs"
	@echo "  make ps              Show running containers"
	@echo "  make clean           Stop and remove containers + volumes"
	@echo "  make reset           Full reset (clean + rebuild)"
	@echo "  make shell-api       Open shell inside API container"
	@echo "  make shell-postgres  Open psql in Postgres container"
	@echo "  make kafka-topics    List all Kafka topics"
	@echo "  make kafka-consume   Watch audio_jobs topic messages"
	@echo ""

# ─── Lifecycle ────────────────────────────────────────────────────────────────

up:
	@echo "▶ Starting ConversaFlow..."
	docker compose up -d --build
	@echo "✓ All services started. API: http://localhost:8000/docs"

down:
	@echo "▶ Stopping ConversaFlow..."
	docker compose down
	@echo "✓ Stopped."

logs:
	docker compose logs -f

logs-api:
	docker compose logs -f api

logs-transcription:
	docker compose logs -f transcription-worker

logs-analysis:
	docker compose logs -f analysis-worker

ps:
	docker compose ps

clean:
	@echo "▶ Removing containers and volumes..."
	docker compose down -v --remove-orphans
	@echo "✓ Cleaned."

reset: clean up

# ─── Debug Shells ─────────────────────────────────────────────────────────────

shell-api:
	docker compose exec api /bin/bash

shell-postgres:
	docker compose exec postgres psql -U conversaflow -d conversaflow

# ─── Kafka Utilities ──────────────────────────────────────────────────────────

kafka-topics:
	docker compose exec kafka kafka-topics \
		--bootstrap-server localhost:9092 \
		--list

kafka-consume-audio:
	@echo "▶ Watching audio_jobs topic (Ctrl+C to stop)..."
	docker compose exec kafka kafka-console-consumer \
		--bootstrap-server localhost:9092 \
		--topic audio_jobs \
		--from-beginning

kafka-consume-transcripts:
	@echo "▶ Watching transcript_jobs topic (Ctrl+C to stop)..."
	docker compose exec kafka kafka-console-consumer \
		--bootstrap-server localhost:9092 \
		--topic transcript_jobs \
		--from-beginning
