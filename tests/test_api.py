import pytest
from decimal import Decimal
from unittest.mock import AsyncMock, patch
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession
from app.models.product import Product

@pytest.mark.asyncio
async def test_health_check_api(client: AsyncClient):
    """
    測試 FastAPI 健康檢查 API。
    確保：
    1. HTTP 狀態碼回傳 200。
    2. 資料庫探針檢測正常，回傳 "database": "healthy"。
    3. 設定載入正常，包含 app_name 與 environment。
    """
    response = await client.get("/health")
    assert response.status_code == 200
    
    data = response.json()
    assert data["status"] == "healthy"
    assert data["database"] == "healthy"
    assert "app_name" in data
    assert "environment" in data

@pytest.mark.asyncio
async def test_create_order_success(client: AsyncClient, db_session: AsyncSession):
    """
    測試搶購下單成功流程。
    """
    # 1. 建立測試商品
    product = Product(
        name="限量和牛堡",
        price=Decimal("299.00"),
        stock=10
    )
    db_session.add(product)
    await db_session.commit()

    # 2. Mock Redis 與 Kafka 服務
    with patch("app.api.endpoints.orders.redis_service") as mock_redis, \
         patch("app.api.endpoints.orders.kafka_service") as mock_kafka:
         
        mock_redis.pre_deduct_stock = AsyncMock(return_value=1)
        mock_kafka.send_order_event = AsyncMock()

        # 3. 發送搶購點單請求
        payload = {
            "product_id": product.id,
            "quantity": 2,
            "channel": "WEB"
        }
        response = await client.post("/orders/", json=payload)
        
        # 4. 驗證 API 響應
        assert response.status_code == 202
        data = response.json()
        assert data["status"] == "PENDING"
        assert data["price"] == "299.00"
        assert data["total_amount"] == "598.00"
        assert "order_sn" in data
        assert data["message"] == "點單已受理，正在排隊處理中"
        
        # 5. 驗證 Mock 被呼叫的參數
        mock_redis.pre_deduct_stock.assert_called_once_with(
            product_id=product.id,
            quantity=2
        )
        mock_kafka.send_order_event.assert_called_once()

@pytest.mark.asyncio
async def test_create_order_redis_not_initialized(client: AsyncClient, db_session: AsyncSession):
    """
    測試 Redis 快取未初始化時，API 會自動同步資料庫庫存到 Redis 並重試成功。
    """
    product = Product(
        name="限量和牛堡",
        price=Decimal("299.00"),
        stock=10
    )
    db_session.add(product)
    await db_session.commit()

    with patch("app.api.endpoints.orders.redis_service") as mock_redis, \
         patch("app.api.endpoints.orders.kafka_service") as mock_kafka:
         
        # 模擬第一次預扣回傳 -1 (未初始化)，第二次重試回傳 1 (扣減成功)
        mock_redis.pre_deduct_stock = AsyncMock(side_effect=[-1, 1])
        mock_redis.client = AsyncMock()
        mock_redis.client.setnx = AsyncMock(return_value=True)
        mock_kafka.send_order_event = AsyncMock()

        payload = {
            "product_id": product.id,
            "quantity": 2,
            "channel": "WEB"
        }
        response = await client.post("/orders/", json=payload)
        
        assert response.status_code == 202
        # 驗證是否正確執行 setnx 將 DB 庫存寫入 Redis
        mock_redis.client.setnx.assert_called_once_with(
            f"product:stock:{product.id}", 10
        )
        # 驗證總共呼叫了 2 次預扣庫存
        assert mock_redis.pre_deduct_stock.call_count == 2

@pytest.mark.asyncio
async def test_create_order_insufficient_stock(client: AsyncClient, db_session: AsyncSession):
    """
    測試搶購商品庫存不足。
    """
    product = Product(
        name="限量和牛堡",
        price=Decimal("299.00"),
        stock=1
    )
    db_session.add(product)
    await db_session.commit()

    with patch("app.api.endpoints.orders.redis_service") as mock_redis:
        mock_redis.pre_deduct_stock = AsyncMock(return_value=-2)

        payload = {
            "product_id": product.id,
            "quantity": 2,
            "channel": "WEB"
        }
        response = await client.post("/orders/", json=payload)
        
        assert response.status_code == 400
        data = response.json()
        assert "已被搶購一空" in data["detail"]

@pytest.mark.asyncio
async def test_create_order_product_not_found(client: AsyncClient):
    """
    測試點購不存在的商品。
    """
    payload = {
        "product_id": 99999,
        "quantity": 1,
        "channel": "WEB"
    }
    response = await client.post("/orders/", json=payload)
    assert response.status_code == 404
    data = response.json()
    assert "商品不存在" in data["detail"]

