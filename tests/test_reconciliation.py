from decimal import Decimal
from unittest.mock import patch, AsyncMock
import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.product import Product
from app.services.reconciliation import stock_reconciliation_worker
from app.services.order_service import order_service

# ------------------------------------------------------------------------------
# 測試輔助工具：模擬 Session 內容管理器 (與 Worker 測試相同，保持連線在同一個交易中)
# ------------------------------------------------------------------------------
class MockSessionContext:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def __aenter__(self) -> AsyncSession:
        return self.session

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        pass

@pytest.fixture(autouse=True)
def mock_reconciliation_db_session(db_session: AsyncSession):
    """
    自動套用到本檔案中的所有測試案例。
    將對帳 Worker 內部的資料庫連線工廠替換為 MockSessionContext。
    """
    with patch("app.services.order_service.async_session_maker", return_value=MockSessionContext(db_session)):
        yield

# ------------------------------------------------------------------------------
# 測試案例
# ------------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_reconciliation_no_action_when_consistent(db_session: AsyncSession):
    """
    測試案例一：快取與資料庫庫存完全一致。
    驗證：
    - 對帳 Worker 不會執行任何快取覆寫 (set) 操作。
    """
    # 1. 建立測試商品 (實體庫存 = 10)
    product = Product(
        name="限量和牛堡",
        price=Decimal("290.00"),
        stock=10
    )
    db_session.add(product)
    await db_session.flush()

    # 2. Mock Redis 服務：模擬回傳快取庫存 = 10 (與 DB 一致)
    with patch.object(order_service, "redis_service") as mock_redis:
        mock_redis.client = AsyncMock()
        mock_redis.client.get = AsyncMock(return_value="10")
        mock_redis.client.set = AsyncMock()

        # 3. 執行對帳
        await stock_reconciliation_worker.reconcile_stocks()

        # 4. 驗證沒有觸發任何修正 set 動作
        mock_redis.client.set.assert_not_called()


@pytest.mark.asyncio
async def test_reconciliation_auto_correct_mismatch(db_session: AsyncSession):
    """
    測試案例二：快取與資料庫庫存不一致 (快取偏低)。
    驗證：
    - 對帳 Worker 偵測到差異。
    - 自動調用 Redis set 將庫存修正回 PostgreSQL 實體庫存 (10)。
    """
    # 1. 建立測試商品 (實體庫存 = 10)
    product = Product(
        name="限量和牛堡",
        price=Decimal("290.00"),
        stock=10
    )
    db_session.add(product)
    await db_session.flush()

    # 2. Mock Redis 服務：模擬回傳快取偏低為 5
    with patch.object(order_service, "redis_service") as mock_redis:
        mock_redis.client = AsyncMock()
        mock_redis.client.get = AsyncMock(return_value="5")
        mock_redis.client.set = AsyncMock()

        # 3. 執行對帳
        await stock_reconciliation_worker.reconcile_stocks()

        # 4. 驗證 set 是否被正確調用，將 Redis 覆寫為實體庫存 (10)
        mock_redis.client.set.assert_called_once_with(
            f"product:stock:{product.id}", 10
        )


@pytest.mark.asyncio
async def test_reconciliation_skip_when_redis_key_not_exists(db_session: AsyncSession):
    """
    測試案例三：Redis 中無該商品鍵值 (搶購活動未開啟)。
    驗證：
    - 對帳 Worker 自動跳過，不進行任何初始化或覆寫。
    """
    # 1. 建立測試商品
    product = Product(
        name="限量和牛堡",
        price=Decimal("290.00"),
        stock=10
    )
    db_session.add(product)
    await db_session.flush()

    # 2. Mock Redis 服務：模擬 Key 不存在 (回傳 None)
    with patch.object(order_service, "redis_service") as mock_redis:
        mock_redis.client = AsyncMock()
        mock_redis.client.get = AsyncMock(return_value=None)
        mock_redis.client.set = AsyncMock()

        # 3. 執行對帳
        await stock_reconciliation_worker.reconcile_stocks()

        # 4. 驗證沒有觸發任何 set 覆寫動作
        mock_redis.client.set.assert_not_called()
