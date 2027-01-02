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

`POST /internal/orders` and `GET /internal/orders?checkout_group_id=` require `X-Internal-Service-Token`. POST also requires `Idempotency-Key` equal to the UUIDv7 checkout group ID. The create transaction saves the group orders, items, vouchers, pending invoices, initial history, outbox intents, COD commit intents, and an idempotency response snapshot. A replay of the same JSON with the same key returns the saved response; changed input conflicts. The GET endpoint helps Checkout discover whether a group was saved after a timeout. VNPAY initially returns `payment_next_action.type=RETRY_LATER`; after Payment creates the QR, GET exposes the URL. COD returns `PENDING_INVENTORY` until Inventory confirms commit. See the local `report/phase-2.md` for details.

## Phase 3 Payment and Inventory

Flyway V004–V006 add Payment create, Inventory release, refund and COD void intents. Set `PAYMENT_SERVICE_BASE_URL`, `INVENTORY_SERVICE_BASE_URL`, `PAYMENT_ORDER_INTERNAL_TOKEN` and `INVENTORY_INTERNAL_TOKEN` to the target services' actual values. Set `ORDER_PHASE3_ENABLED=true` to start workers, outbox publishing and Kafka consumers together; `ORDER_PHASE3_CONSUMER_ENABLED` can override just the consumers during staged rollout. The default is disabled. Use a unique Kafka consumer group per environment and monitor `PENDING` intents, outbox lag, Kafka consumer lag and refund `REQUESTED` backlog.

COD is confirmed only after Inventory reports COMMITTED. VNPAY is confirmed only after Payment SUCCESS and Inventory COMMITTED. A stock failure cancels the whole checkout group before fulfillment, releases its reservations, schedules one full refund if VNPAY already captured, or voids its COD Payment. Refund stays `REQUESTED` until Finance verifies the provider outcome. Payment's separate `app.payment.expiry.enabled` flag starts its expiry job. A signed late success after expiry is captured and compensated by Order. Run `mvn clean verify` with Docker to exercise MySQL 8.4, Kafka 3.8 and HTTP contract tests. See ignored `report/phase-3.md` for the file-by-file explanation.

## Seller fulfillment and export

Start local export storage with `docker compose up -d minio` alongside MySQL and Kafka. MinIO listens on `localhost:9000` (console `9001`). Set `ORDER_MINIO_ACCESS_KEY`, `ORDER_MINIO_SECRET_KEY`, `ORDER_MINIO_ENDPOINT` and `ORDER_EXPORT_BUCKET` in `.env`; `.env.example` shows local-only values. Export creates the bucket on demand, stores CSV/XLSX, and returns a presigned GET URL valid for `ORDER_EXPORT_URL_TTL_SECONDS` (default 1800). Browsers must be able to reach the configured endpoint.

Seller ACCEPT transitions `CONFIRMED` to `PROCESSING`; bulk ACCEPT processes up to 100 orders independently and replays a stored result under the same key/body. Carrier quotes and SHIP require configured Auth User/Shipment URLs and internal tokens. SHIP stores the exact Shipment request and key before calling Shipment. A `202` or timeout returns `PENDING_RECONCILIATION` while Order remains `PROCESSING`; the scheduled worker replays the same request. Only confirmed Shipment create with tracking or a Shipment event moves Order to `SHIPPED`. `shipment.delivered` records carrier delivery in `shipment_status` and `shipment_delivered_at`. The owning buyer may then call `POST /orders/{orderId}/confirm-delivery` to move the order to `DELIVERED`. A worker completes still unconfirmed orders 7 days after carrier delivery (configurable with `ORDER_DELIVERY_AUTO_CONFIRM_DAYS`). See `report/phase-6.md` locally for the detailed file-by-file report.

## Continuous integration

GitHub Actions runs `mvn --batch-mode --no-transfer-progress verify` on pull requests, pushes to `main` or `develop`, and manual dispatch. The Ubuntu runner has Docker for Testcontainers; tests start disposable MySQL and Kafka containers. No local `.env`, shared Compose stack, or repository secrets are required for the test job.

JUnit tests named `*Test` run with Surefire; integration tests named `*IT` run with Failsafe during `verify`. Keep external dependency tests self-contained with Testcontainers or test doubles, and add new Testcontainers modules to `pom.xml` when needed. Test reports are uploaded if CI fails. Run the same gate locally with `mvn verify` while Docker is available.

## Invoice issuance

Set `ORDER_INVOICE_ENABLED=true` after configuring `ORDER_INVOICE_MINIO_ENDPOINT`, access key, secret key, bucket and `ORDER_INVOICE_PUBLIC_BASE_URL`. The public base URL must be the Gateway origin reachable by buyers. Enable `ORDER_PHASE3_ENABLED=true` for the outbox publisher. The worker issues invoices after payment succeeds and the order is confirmed. It stores private PDF objects in MinIO and publishes `invoice.issued` through the outbox to `INVOICE_EVENTS_TOPIC`. Buyers download through `/orders/{orderId}/invoice/pdf` after Gateway authentication.

## Release operations

Outbox publishing uses a MySQL claim and bounded retry. After 10 failures an event enters DLQ. Set a separate `ORDER_OPS_TOKEN` and replay an investigated event with `POST /internal/ops/outbox/{eventId}/replay` from the private network. Monitor `order_outbox_pending` and `order_outbox_dlq` at `/actuator/prometheus`; restrict that endpoint to the monitoring network. See [release runbook](docs/runbooks/order-release.md) for canary, reconciliation and rollback.
