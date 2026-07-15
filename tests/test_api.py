import pytest
from decimal import Decimal
from unittest.mock import AsyncMock, patch
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession
from app.models.product import Product
from app.models.order import Order, OrderStatus
from app.services.order_service import order_service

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
    with patch.object(order_service, "redis_service") as mock_redis, \
         patch.object(order_service, "kafka_service") as mock_kafka:
         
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

    with patch.object(order_service, "redis_service") as mock_redis, \
         patch.object(order_service, "kafka_service") as mock_kafka:
         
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

    with patch.object(order_service, "redis_service") as mock_redis:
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

@pytest.mark.asyncio
async def test_pay_order_success(client: AsyncClient, db_session: AsyncSession):
    """
    測試支付成功流程，確認訂單狀態變更為 PAID。
    """
    product = Product(
        name="限量和牛堡",
        price=Decimal("299.00"),
        stock=8
    )
    db_session.add(product)
    await db_session.commit()

    order = Order(
        order_sn="ORD-PAY-SUCCESS-777",
        product_id=product.id,
        quantity=2,
        price=Decimal("299.00"),
        total_amount=Decimal("598.00"),
        status=OrderStatus.PENDING
    )
    db_session.add(order)
    await db_session.commit()

    response = await client.post(f"/orders/{order.order_sn}/pay?payment_success=true")
    assert response.status_code == 200
    
    data = response.json()
    assert data["status"] == "PAID"
    assert "付款成功" in data["message"]
    
    # 驗證資料庫狀態已更新
    await db_session.refresh(order)
    assert order.status == OrderStatus.PAID

@pytest.mark.asyncio
async def test_pay_order_failed_and_rollback(client: AsyncClient, db_session: AsyncSession):
    """
    測試支付失敗/取消流程，驗證：
    1. 訂單狀態變更為 CANCELLED。
    2. PostgreSQL 實體庫存正確回滾。
    3. Redis 快取庫存正確被加回 (incrby)。
    """
    product = Product(
        name="限量和牛堡",
        price=Decimal("299.00"),
        stock=8  # 原庫存
    )
    db_session.add(product)
    await db_session.commit()

    order = Order(
        order_sn="ORD-PAY-FAILED-555",
        product_id=product.id,
        quantity=2,
        price=Decimal("299.00"),
        total_amount=Decimal("598.00"),
        status=OrderStatus.PENDING
    )
    db_session.add(order)
    await db_session.commit()

    with patch.object(order_service, "redis_service") as mock_redis:
        mock_redis.client = AsyncMock()
        mock_redis.client.incrby = AsyncMock(return_value=10)

        response = await client.post(f"/orders/{order.order_sn}/pay?payment_success=false")
        assert response.status_code == 200
        
        data = response.json()
        assert data["status"] == "CANCELLED"
        assert "付款失敗" in data["message"]
        
        # 驗證資料庫訂單狀態為 CANCELLED
        await db_session.refresh(order)
        assert order.status == OrderStatus.CANCELLED
        
        # 驗證 PostgreSQL 實體庫存已回滾 (8 + 2 = 10)
        await db_session.refresh(product)
        assert product.stock == 10
        
        # 驗證 Redis 快取釋放被正確呼叫
        mock_redis.client.incrby.assert_called_once_with(
            f"product:stock:{product.id}", 2
        )

@pytest.mark.asyncio
async def test_pay_order_not_found_or_invalid_status(client: AsyncClient, db_session: AsyncSession):
    """
    測試異常流程：
    1. 訂單不存在時，回傳 404。
    2. 訂單非 PENDING 狀態時，回傳 400。
    """
    # 測試一：不存在的訂單
    response = await client.post("/orders/ORD-NONEXISTENT/pay?payment_success=true")
    assert response.status_code == 404
    assert "訂單不存在" in response.json()["detail"]

    # 測試二：非 PENDING 的訂單
    product = Product(
        name="限量和牛堡",
        price=Decimal("299.00"),
        stock=8
    )
    db_session.add(product)
    await db_session.commit()

    order = Order(
        order_sn="ORD-PAY-INVALID-STATUS-111",
        product_id=product.id,
        quantity=2,
        price=Decimal("299.00"),
        total_amount=Decimal("598.00"),
        status=OrderStatus.PAID  # 已付款狀態
    )
    db_session.add(order)
    await db_session.commit()

    response = await client.post(f"/orders/{order.order_sn}/pay?payment_success=true")
    assert response.status_code == 400
    assert "無法進行付款" in response.json()["detail"]


