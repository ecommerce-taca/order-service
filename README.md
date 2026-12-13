# Order Service

Order Service skeleton for the Taca e-commerce platform. Runtime baseline: Java 25, Spring Boot 4.0.6, MySQL 8.4 and Kafka.

## Local setup

1. Start Order's isolated local dependencies with `docker compose up -d mysql kafka`.
2. Set local-only credentials in `.env`. The application imports `.env` automatically when launched from this repository. Never commit `.env` or production secrets.
3. Run `mvn spring-boot:run` from the repository root.
4. Check `GET /health/live` and `GET /health/ready` on port 8080.

`/health/live` checks only the process. `/health/ready` checks MySQL and Kafka with bounded timeouts, returning HTTP 200 when both are available and HTTP 503 otherwise. Health responses do not expose connection details.

Compose provisions a dedicated `orderdb` database and a separate Kafka broker on localhost ports 3306 and 9092, with its own persistent MySQL volume. Its credentials are local development values only. Secrets for CI/production must come from the deployment secret manager. `ORDER_INTERNAL_TOKEN` is distinct from `AUTH_USER_INTERNAL_TOKEN`.

## Phase 0 scope

This repository currently contains only bootstrap, configuration, and operational health endpoints. Order domain APIs and database schema are implemented in later roadmap phases.
