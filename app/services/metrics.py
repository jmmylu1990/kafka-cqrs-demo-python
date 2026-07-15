from prometheus_client import Gauge, Counter

# ==========================================
# 📊 自訂 Prometheus 監控指標
# ==========================================

# 1. Redis 快取庫存 Gauge
REDIS_STOCK_GAUGE = Gauge(
    "flash_sale_redis_stock",
    "Current stock level of products in Redis cache",
    ["product_id"]
)

# 2. 本地 Outbox 暫存表堆積數量 Gauge
OUTBOX_PENDING_GAUGE = Gauge(
    "flash_sale_outbox_pending_events",
    "Number of pending flash-sale order events currently queued in the PostgreSQL outbox_events table"
)

# 3. 訂單狀態與計數 Counter
# status 標籤分組為: PENDING (已接單寫入 DB)、PAID (付款成功)、CANCELLED (付款取消/庫存回退)
ORDERS_COUNT_TOTAL = Counter(
    "flash_sale_orders_count_total",
    "Accumulated number of orders processed, partitioned by status",
    ["status"]
)
