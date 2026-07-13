from decimal import Decimal
import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from app.models.product import Product
from app.models.order import Order, OrderChannel, OrderStatus

@pytest.mark.asyncio
async def test_create_and_query_product(db_session: AsyncSession):
    """
    測試 Product 商品模型的寫入與讀取。
    同時驗證：
    1. 價格欄位是否正常解析為精確的 Decimal 類型（避免浮點數誤差）。
    2. 時間戳 created_at 是否具備時區感知 (timezone-aware) 屬性。
    """
    # 建立限量和牛堡測試資料
    new_product = Product(
        name="限量和牛堡",
        description="週五晚上熱銷商品",
        price=Decimal("299.50"),
        stock=10
    )
    db_session.add(new_product)
    await db_session.commit()

    # 從測試庫查詢回來
    stmt = select(Product).where(Product.name == "限量和牛堡")
    db_product = (await db_session.execute(stmt)).scalar_one_or_none()

    assert db_product is not None
    assert db_product.id is not None
    assert db_product.price == Decimal("299.50")
    assert db_product.stock == 10
    assert db_product.created_at is not None
    # 驗證時區資訊存在 (UTC)
    assert db_product.created_at.tzinfo is not None

@pytest.mark.asyncio
async def test_create_order_with_relations(db_session: AsyncSession):
    """
    測試 Order 訂單模型的外鍵關聯與 ORM Relationship 載入。
    """
    # 先建立一個商品作為外鍵目標
    product = Product(
        name="限量和牛堡",
        price=Decimal("299.00"),
        stock=10
    )
    db_session.add(product)
    await db_session.commit()

    # 建立一筆來源為 WEB 線上點餐、狀態為 PENDING 的訂單
    order = Order(
        order_sn="ORD-TEST-20260712-001",
        product_id=product.id,
        quantity=2,
        price=Decimal("299.00"),
        total_amount=Decimal("598.00"),
        channel=OrderChannel.WEB,
        status=OrderStatus.PENDING
    )
    db_session.add(order)
    await db_session.commit()

    # 透過唯一序號查詢，並透過 SQLAlchemy relationship 直接存取商品資訊
    stmt = select(Order).where(Order.order_sn == "ORD-TEST-20260712-001")
    db_order = (await db_session.execute(stmt)).scalar_one_or_none()

    assert db_order is not None
    assert db_order.id is not None
    assert db_order.quantity == 2
    assert db_order.channel == OrderChannel.WEB
    assert db_order.status == OrderStatus.PENDING
    
    # 驗證關聯查詢是否正常運作 (Relationship loading)
    assert db_order.product.name == "限量和牛堡"

@pytest.mark.asyncio
async def test_order_sn_uniqueness_idempotency(db_session: AsyncSession):
    """
    測試 唯一序號 (order_sn) 的資料庫 Unique Constraint 約束。
    
    此測試能證明：若 Worker 重複寫入相同序號的訂單時，資料庫會拒絕寫入，
    這是我們在分散式高併發環境下實作「最終一致性」與「防重（冪等性）」的最後底線。
    """
    # 建立商品
    product = Product(
        name="限量和牛堡",
        price=Decimal("299.00"),
        stock=10
    )
    db_session.add(product)
    await db_session.commit()

    # 建立第一筆訂單
    order1 = Order(
        order_sn="ORD-DUPLICATE-SN-999",
        product_id=product.id,
        quantity=1,
        price=Decimal("299.00"),
        total_amount=Decimal("299.00")
    )
    db_session.add(order1)
    await db_session.commit()

    # 建立第二筆序號完全一樣的訂單
    order2 = Order(
        order_sn="ORD-DUPLICATE-SN-999",
        product_id=product.id,
        quantity=1,
        price=Decimal("299.00"),
        total_amount=Decimal("299.00")
    )
    db_session.add(order2)

    # 預期 commit 時會引發 IntegrityError (唯一鍵衝突)
    with pytest.raises(IntegrityError):
        await db_session.commit()
