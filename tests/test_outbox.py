from decimal import Decimal
from unittest.mock import AsyncMock, patch
import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.product import Product
from app.models.outbox import OutboxEvent
from app.services.outbox_publisher import outbox_publisher_worker
from app.services.order_service import order_service

# ------------------------------------------------------------------------------
# 測試輔助工具：模擬 Session 內容管理器 (確保 Worker 與測試執行在同一個交易連線中)
# ------------------------------------------------------------------------------
class MockSessionContext:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def __aenter__(self) -> AsyncSession:
        return self.session

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        pass

@pytest.fixture(autouse=True)
def mock_outbox_db_session(db_session: AsyncSession):
    """
    自動替換 outbox_publisher 內部的資料庫連線，使測試能共享同一 Transaction。
    """
    with patch("app.services.order_service.async_session_maker", return_value=MockSessionContext(db_session)):
        yield


# ------------------------------------------------------------------------------
# 測試案例
# ------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_orders_api_fallback_to_outbox(client: AsyncClient, db_session: AsyncSession):
    """
    測試案例一：Kafka 當機時，API 降級寫入 Outbox 暫存表。
    驗證：
    - 當 `kafka_service.send_order_event` 拋出例外。
    - API 成功返回 202 狀態碼，提示排隊可能延遲。
    - 資料庫中成功新增一筆 `PENDING` 狀態的 `OutboxEvent`。
    - Redis 中的預扣庫存**沒有**被 rollback 加回。
    """
    # 1. 建立測試商品 (庫存 10)
    product = Product(
        name="極客和牛堡",
        price=Decimal("300.00"),
        stock=10
    )
    db_session.add(product)
    await db_session.commit()

    payload = {
        "product_id": product.id,
        "quantity": 2,
        "channel": "WEB"
    }

    # 2. Mock Redis 與 Kafka：模擬 Kafka 拋出連線例外
    with patch.object(order_service, "redis_service") as mock_redis, \
         patch.object(order_service, "kafka_service") as mock_kafka:
        
        mock_redis.pre_deduct_stock = AsyncMock(return_value=0)  # 扣減成功
        mock_redis.client = AsyncMock()
        mock_redis.client.incrby = AsyncMock()
        
        mock_kafka.send_order_event = AsyncMock(side_effect=Exception("Kafka connection lost"))

        # 3. 發送搶購 API 請求
        response = await client.post("/orders/", json=payload)

        # 4. 驗證 API 依然回傳 202 Accepted，且包含降級提示訊息
        assert response.status_code == 202
        assert "系統繁忙，排隊處理可能稍有延遲" in response.json()["message"]

        # 5. 驗證資料庫是否已成功寫入 OutboxEvent 暫存紀錄
        stmt = select(OutboxEvent).where(OutboxEvent.order_sn == response.json()["order_sn"])
        outbox_entry = (await db_session.execute(stmt)).scalar_one_or_none()
        
        assert outbox_entry is not None
        assert outbox_entry.product_id == product.id
        assert outbox_entry.quantity == 2
        assert outbox_entry.status == "PENDING"
        assert outbox_entry.price == Decimal("300.00")
        assert outbox_entry.total_amount == Decimal("600.00")

        # 6. 驗證 Redis 庫存**沒有**被回退加回 (表示訂單已被降級保留，並未取消)
        mock_redis.client.incrby.assert_not_called()


@pytest.mark.asyncio
async def test_outbox_publisher_success(db_session: AsyncSession):
    """
    測試案例二：Kafka 復原後，背景 Worker 重送 Outbox 事件成功。
    驗證：
    - 待發送 `PENDING` 事件存在。
    - 當 `kafka_service.send_order_event` 發送成功。
    - 該 Outbox 事件被 Kafka 成功收錄後，Outbox 紀錄被從資料庫**刪除**（保持輕量）。
    """
    # 1. 建立 PENDING 的 Outbox 紀錄
    event = OutboxEvent(
        order_sn="ORD-TEST-OUTBOX-111",
        product_id=1,
        quantity=2,
        price=Decimal("300.00"),
        total_amount=Decimal("600.00"),
        channel="WEB",
        status="PENDING",
        retry_count=0
    )
    db_session.add(event)
    await db_session.commit()

    # 2. Mock Kafka 服務，模擬發送成功
    with patch.object(order_service, "kafka_service") as mock_kafka:
        mock_kafka.send_order_event = AsyncMock()

        # 3. 執行重發任務
        await outbox_publisher_worker.publish_pending_events()

        # 4. 驗證 Kafka 的發送端點被正確呼叫
        mock_kafka.send_order_event.assert_called_once_with(
            order_sn="ORD-TEST-OUTBOX-111",
            product_id=1,
            quantity=2,
            channel="WEB",
            price=Decimal("300.00"),
            total_amount=Decimal("600.00")
        )

        # 5. 驗證該 Outbox 紀錄是否已自資料庫刪除 (查無此筆即代表刪除成功)
        stmt = select(OutboxEvent).where(OutboxEvent.order_sn == "ORD-TEST-OUTBOX-111")
        entry = (await db_session.execute(stmt)).scalar_one_or_none()
        assert entry is None


@pytest.mark.asyncio
async def test_outbox_publisher_retry_limit_dlq(db_session: AsyncSession):
    """
    測試案例三：重試次數超限 (>= 5)，轉入死信狀態 (FAILED_DEAD)。
    驗證：
    - PENDING 狀態且 retry_count = 4 (前 4 次已失敗) 的事件。
    - 當重發再次失敗 (第 5 次失敗)。
    - 事件狀態更新為 "FAILED_DEAD" (DLQ)，且沒有被刪除，以供後續人工排查。
    """
    # 1. 建立 retry_count = 4 且即將嘗試第 5 次的事件
    event = OutboxEvent(
        order_sn="ORD-TEST-OUTBOX-DLQ-999",
        product_id=1,
        quantity=2,
        price=Decimal("300.00"),
        total_amount=Decimal("600.00"),
        channel="WEB",
        status="PENDING",
        retry_count=4
    )
    db_session.add(event)
    await db_session.commit()

    # 2. Mock Kafka 服務，模擬發送持續失敗
    with patch.object(order_service, "kafka_service") as mock_kafka:
        mock_kafka.send_order_event = AsyncMock(side_effect=Exception("Broker unavailable"))

        # 3. 執行重發任務
        await outbox_publisher_worker.publish_pending_events()

        # 4. 驗證資料庫並未刪除該事件，且狀態更新為 FAILED_DEAD，已進入 DLQ
        await db_session.refresh(event)
        assert event.status == "FAILED_DEAD"
        assert event.retry_count == 5
