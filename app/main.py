from contextlib import asynccontextmanager
from fastapi import FastAPI
from app.config import settings
from app.api.router import api_router
from app.services import redis_service, kafka_service
from app.services.worker import order_consumer_worker
from app.services.reconciliation import stock_reconciliation_worker
from app.services.outbox_publisher import outbox_publisher_worker
from prometheus_fastapi_instrumentator import Instrumentator

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    FastAPI 生命週期 (Lifespan) 管理器。
    
    負責管理整個應用程式級別的共享連線資源 (Connection Pools)：
    - Startup: 啟動 Redis、Kafka 生產者、背景訂單 Consumer Worker、背景定期對帳任務與 Outbox 重發器。
    - Shutdown: 確保釋放所有連線 Socket，防止連線洩漏與資源耗盡。
    """
    # ------------------ 啟動階段 (Startup) ------------------
    # 1. 初始化 Redis 服務 (包含連線池建立與 Lua 腳本載入)
    await redis_service.initialize(redis_url=settings.REDIS_URL)
    
    # 2. 啟動非同步 Kafka 生產者 (建立 TCP 連線至 Brokers)
    await kafka_service.initialize(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        topic=settings.KAFKA_TOPIC
    )
    
    # 3. 啟動背景訂單 Consumer Worker
    await order_consumer_worker.start()
    
    # 4. 啟動背景定期對帳與自動庫存補償任務 (本機設定為 30 秒執行一次)
    await stock_reconciliation_worker.start(interval_seconds=30)
    
    # 5. 啟動本地 Outbox 重發發送器 (每 5 秒掃描重送一次)
    await outbox_publisher_worker.start(interval_seconds=5)
    
    yield  # 應用程式在此時點開始對外提供服務，接收 API 請求
    
    # ------------------ 關閉階段 (Shutdown) ------------------
    # 1. 停止本地 Outbox 重發發送器
    await outbox_publisher_worker.stop()
    
    # 2. 停止背景定期對帳與自動庫存補償任務
    await stock_reconciliation_worker.stop()
    
    # 3. 停止背景訂單 Consumer Worker
    await order_consumer_worker.stop()
    
    # 4. 安全關閉 Redis 連線池
    await redis_service.close()
    
    # 5. 安全關閉 Kafka 生產者連線
    await kafka_service.close()

app = FastAPI(
    title=settings.APP_NAME,
    debug=settings.DEBUG,
    version="1.0.0",
    lifespan=lifespan
)

# 掛載主要路由
app.include_router(api_router)

# 初始化與掛載 Prometheus FastAPI 收集器，並曝露 /metrics 端點
Instrumentator().instrument(app).expose(app)
