# Order Service

Order Service skeleton for the Taca e-commerce platform. Runtime baseline: Java 25, Spring Boot 4.0.6, MySQL 8.4 and Kafka.

## Local setup

1. Start Order's isolated local dependencies with `docker compose up -d mysql kafka`.
2. Set local-only credentials in `.env`. The application imports `.env` automatically when launched from this repository. Never commit `.env` or production secrets.
3. Run `mvn spring-boot:run` from the repository root.
4. Check `GET /health/live` and `GET /health/ready` on port 8080.

`/health/live` checks only the process. `/health/ready` checks MySQL and Kafka with bounded timeouts, returning HTTP 200 when both are available and HTTP 503 otherwise. Health responses do not expose connection details.

Compose provisions a dedicated `orderdb` database and a separate Kafka broker on localhost ports 3306 and 9092, with its own persistent MySQL volume. Its credentials are local development values only. Secrets for CI/production must come from the deployment secret manager. `ORDER_INTERNAL_TOKEN` is distinct from `AUTH_USER_INTERNAL_TOKEN`.

## Phase 1 database and domain

Flyway applies V001 and V002 on startup to the existing `orderdb` created by Compose. V002 adds the COD `PENDING_INVENTORY` state plus durable Inventory commit and Shipment create intents. COD may become `CONFIRMED` only after the matching Inventory intent is marked `COMMITTED`; a pending COD order cannot be accepted or shipped. The repository saves an order graph, initial history, outbox event and COD intent atomically. Run `mvn verify` with Docker Desktop available for domain and MySQL 8.4 Testcontainers checks. Commit retry/reconciliation, Kafka publishing and Shipment orchestration follow in later phases.

## Phase 2 internal create and recovery

`POST /internal/orders` and `GET /internal/orders?checkout_group_id=` require `X-Internal-Service-Token`. POST also requires `Idempotency-Key` equal to the UUIDv7 checkout group ID. The create transaction saves the group orders, items, vouchers, pending invoices, initial history, outbox intents, COD commit intents, and an idempotency response snapshot. A replay of the same JSON with the same key returns the saved response; changed input conflicts. The GET endpoint helps Checkout discover whether a group was saved after a timeout. VNPAY returns `payment_next_action.type=RETRY_LATER` until the Payment integration in Phase 3; COD returns `PENDING_INVENTORY` until Inventory confirms commit. See the local `report/phase-2.md` for details.

## Continuous integration

GitHub Actions runs `mvn --batch-mode --no-transfer-progress verify` on pull requests, pushes to `main` or `develop`, and manual dispatch. The Ubuntu runner has Docker for Testcontainers; tests start their own disposable MySQL or, in later phases, Kafka containers. No local `.env`, shared Compose stack, or repository secrets are required for the test job.

JUnit tests named `*Test` run with Surefire; integration tests named `*IT` run with Failsafe during `verify`. Keep external dependency tests self-contained with Testcontainers or test doubles, and add new Testcontainers modules to `pom.xml` when needed. Test reports are uploaded if CI fails. Run the same gate locally with `mvn verify` while Docker is available.
