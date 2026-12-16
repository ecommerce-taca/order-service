# Order Service release và đối soát

## Điều kiện trước rollout

1. Chạy `mvn verify` với Docker để kiểm MySQL, Kafka và MinIO Testcontainers. Kiểm Flyway V001–V009 trên database staging rỗng và database đã ở V008.
2. Cấu hình `ORDER_DB_*`, `KAFKA_BOOTSTRAP_SERVERS`, token nội bộ, endpoint Payment/Inventory/Shipment/Checkout/Auth, MinIO export/invoice và `ORDER_INVOICE_PUBLIC_BASE_URL` trỏ Gateway origin. Không đưa secret vào Git.
3. Tạo topic `order.events.v1`, `invoice.events.v1`, `payment.events.v1`, `inventory.events.v1`, `shipment.events.v1`; kiểm consumer Notification/Shipment/Inventory. Bật `ORDER_PHASE3_ENABLED` và `ORDER_INVOICE_ENABLED` sau khi dependencies sẵn sàng.
4. Gateway route `/api/v1/orders/**` và `/api/v1/seller/orders/**` tới Order theo path ứng dụng mong đợi. Chỉ Gateway được gắn `X-User-ID`, `X-User-Roles`, `X-User-Shop-Scope`. Chặn client tự gửi các header này. Route `/internal/**` chỉ ở private network. `/actuator/prometheus` chỉ cho Prometheus scrape trong private network.

## Canary và đối soát

Triển khai một instance trước. Kiểm `/health/live` và `/health/ready`, rồi gọi buyer/seller API theo quyền. Xác minh COD và VNPAY riêng: một order, một inventory commit, một payment intent, một invoice sau payment SUCCESS, một shipment khi seller SHIP. Đối chiếu `orders.status`, `payment_status`, `inventory_commit_intents`, `shipment_create_intents`, `invoices.status`, `outbox_events.published_at` và consumer `processed_events` theo ID. Dùng payload không chứa PII trong log.

Theo dõi `order_outbox_pending` và `order_outbox_dlq` trên `/actuator/prometheus`; pending tăng liên tục hoặc DLQ lớn hơn 0 cần điều tra Kafka/topic/consumer. MySQL hoặc Kafka DOWN phải làm `/health/ready` trả 503. Chỉ mở thêm replica khi canary và consumer lag ổn định.

## Xử lý outbox DLQ

Outbox retry tối đa 10 lần với backoff, sau đó ghi `dlq_at`. Tra `event_id`, `event_type`, `aggregate_id`, `attempt_count`, `last_error` và kiểm dependency trước khi replay. Gọi `POST /internal/ops/outbox/{eventId}/replay` từ private network với `X-Internal-Service-Token` chứa token riêng `ORDER_OPS_TOKEN`. Replay giữ nguyên `event_id`; downstream phải dedupe theo ID. Không xóa bản ghi outbox để ép phát lại. Khi producer gửi thành công nhưng DB chưa kịp ghi `published_at`, event có thể gửi lại cùng ID.

## Rollback

Giữ migration V009 vì chỉ bổ sung cột/index. Trước rollout cần chạy image rollback dự kiến trên schema V009 ở staging. Nếu code mới gặp lỗi, tắt `ORDER_PHASE3_ENABLED` và `ORDER_INVOICE_ENABLED`, đưa deployment Order về image đã kiểm tương thích V009, rồi kiểm backlog. Không rollback database bằng cách xóa invoice/outbox. Sau sửa lỗi, bật lại worker và theo dõi backlog giảm. PDF trong MinIO theo invoice ID nên retry không tạo thêm key.

## Giới hạn release

Checkout và Gateway hiện chưa có source trong workspace này. Route, header trust, recalculate và recovery phải được kiểm bằng service thật ở môi trường tích hợp trước khi đánh dấu production rollout hoàn tất. Refund VNPAY vẫn giữ `REQUESTED` chờ Finance đối soát theo contract đã chốt. PDF invoice hiện là tài liệu giao dịch, chưa có dữ liệu pháp nhân/chữ ký số của hóa đơn điện tử pháp lý.
