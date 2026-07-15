from decimal import Decimal
from unittest.mock import patch, AsyncMock
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.product import Product
from app.models.order import Order, OrderChannel, OrderStatus
from app.services.worker import order_consumer_worker

# ------------------------------------------------------------------------------
# 測試輔助工具：模擬 Session 內容管理器
# ------------------------------------------------------------------------------
class MockSessionContext:
    """
    用於單元測試中 Patch 掉 worker 的 async_session_maker。
    使 Worker 運作在與測試案例相同的 db_session 交易中，
    確保：
    1. Worker 能夠讀取到測試案例在 Transaction 中 seeded 的商品資料。
    2. 測試結束後自動回滾，維持測試資料庫純淨。
    """
    def __init__(self, session: AsyncSession):
        self.session = session

    async def __aenter__(self) -> AsyncSession:
        return self.session

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        # 不在 Context 退出時關閉 session，交由 tests/conftest.py 的 fixture 統一關閉與回滾
        pass

@pytest.fixture(autouse=True)
def mock_worker_db_session(db_session: AsyncSession):
    """
    自動套用到本檔案中的所有測試案例。
    將 worker 內部的資料庫連線工廠替換為 MockSessionContext。
    """
    with patch("app.services.order_service.async_session_maker", return_value=MockSessionContext(db_session)):
        yield

# ------------------------------------------------------------------------------
# 測試案例
# ------------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_process_order_event_success(db_session: AsyncSession):
    """
    測試案例一：訂單處理成功。
    驗證：
    1. 商品實體庫存正確被扣減。
    2. 新訂單正確被寫入 PostgreSQL，且狀態為 PENDING。
    """
    # 1. 建立測試商品 (原庫存 = 10)
    product = Product(
        name="限量和牛堡",
        price=Decimal("290.00"),
        stock=10
    )
    db_session.add(product)
    # 使用 flush 將資料送至資料庫，不進行 commit (由外層交易控管)
    await db_session.flush()

    # 2. 模擬 Kafka 點單事件 (購買數量 = 2)
    event = {
        "order_sn": "ORD-WORKER-SUCCESS-999",
        "product_id": product.id,
        "quantity": 2,
        "price": "290.00",
        "total_amount": "580.00",
        "channel": "WEB"
    }

    # 3. 執行 Worker 處理事件
    await order_consumer_worker.process_order_event(event)

    # 4. 驗證商品實體庫存已扣減 (10 - 2 = 8)
    await db_session.refresh(product)
    assert product.stock == 8

    # 5. 驗證訂單已成功寫入 DB，且狀態為 PENDING
    stmt = select(Order).where(Order.order_sn == "ORD-WORKER-SUCCESS-999")
    order = (await db_session.execute(stmt)).scalar_one_or_none()
    
    assert order is not None
    assert order.product_id == product.id
    assert order.quantity == 2
    assert order.price == Decimal("290.00")
    assert order.total_amount == Decimal("580.00")
    assert order.channel == OrderChannel.WEB
    assert order.status == OrderStatus.PENDING


@pytest.mark.asyncio
async def test_process_order_event_idempotency(db_session: AsyncSession):
    """
    測試案例二：等冪性去重。
    驗證：
    1. 若重複收到相同 order_sn 的事件，不會重複新增訂單。
    2. 實體庫存不會被重複扣減。
    """
    # 1. 建立測試商品與一筆「已存在」的訂單
    product = Product(
        name="限量和牛堡",
        price=Decimal("290.00"),
        stock=10
    )
    db_session.add(product)
    await db_session.flush()

    existing_order = Order(
        order_sn="ORD-WORKER-DUP-888",
        product_id=product.id,
        quantity=2,
        price=Decimal("290.00"),
        total_amount=Decimal("580.00"),
        channel=OrderChannel.WEB,
        status=OrderStatus.PENDING
    )
    db_session.add(existing_order)
    await db_session.flush()

    # 2. 模擬再次收到完全相同的訂單事件 (order_sn 相同)
    event = {
        "order_sn": "ORD-WORKER-DUP-888",
        "product_id": product.id,
        "quantity": 2,
        "price": "290.00",
        "total_amount": "580.00",
        "channel": "WEB"
    }

    # 3. 再次執行 Worker 處理事件
    await order_consumer_worker.process_order_event(event)

    # 4. 驗證庫存未受影響 (依然為 10，未再次扣減)
    await db_session.refresh(product)
    assert product.stock == 10

    # 5. 驗證資料庫中以該序號查詢只會有一筆資料
    stmt = select(Order).where(Order.order_sn == "ORD-WORKER-DUP-888")
    orders = (await db_session.execute(stmt)).scalars().all()
    assert len(orders) == 1


@pytest.mark.asyncio
async def test_process_order_event_insufficient_stock(db_session: AsyncSession):
    """
    測試案例三：實體庫存不足處理。
    驗證：
    1. 當實體庫存不足扣減時，庫存不會扣至負數。
    2. 資料庫會寫入一筆狀態為 CANCELLED 的異常訂單紀錄。
    """
    # 1. 建立商品 (原庫存僅有 1 瓶，小於訂單要求的 2 瓶)
    product = Product(
        name="限量和牛堡",
        price=Decimal("290.00"),
        stock=1
    )
    db_session.add(product)
    await db_session.flush()

    event = {
        "order_sn": "ORD-WORKER-CANCEL-555",
        "product_id": product.id,
        "quantity": 2,
        "price": "290.00",
        "total_amount": "580.00",
        "channel": "WEB"
    }

    # 2. 執行 Worker 處理事件
    await order_consumer_worker.process_order_event(event)

    # 3. 驗證商品實體庫存保持為原樣 (1)，未被扣減
    await db_session.refresh(product)
    assert product.stock == 1

    # 4. 驗證資料庫有寫入此筆訂單，且狀態為 CANCELLED
    stmt = select(Order).where(Order.order_sn == "ORD-WORKER-CANCEL-555")
    order = (await db_session.execute(stmt)).scalar_one_or_none()
    
    assert order is not None
    assert order.status == OrderStatus.CANCELLED
    assert order.quantity == 2
