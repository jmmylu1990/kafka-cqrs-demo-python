from datetime import datetime, timezone
import uuid
import logging
from decimal import Decimal
from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update

from app.db.session import get_db_session
from app.models.product import Product
from app.models.order import Order, OrderStatus
from app.models.outbox import OutboxEvent
from app.schemas.order import OrderCreate, OrderResponse
from app.services.redis_service import redis_service
from app.services.kafka_service import kafka_service
from app.services.metrics import REDIS_STOCK_GAUGE, ORDERS_COUNT_TOTAL

logger = logging.getLogger(__name__)
router = APIRouter()

@router.post(
    "/", 
    response_model=OrderResponse, 
    status_code=status.HTTP_202_ACCEPTED,
    summary="搶購點單 API (非同步削峰)"
)
async def create_order(
    order_in: OrderCreate,
    db: AsyncSession = Depends(get_db_session)
):
    """
    高併發秒殺搶購 API (非同步接單模式)。
    
    業務邏輯流程：
    1. 驗證商品是否存在於 PostgreSQL 中。若商品不存在，回傳 404 Not Found。
    2. 利用 Redis Lua 腳本進行原子性庫存預扣 (防超賣)：
       - 若 Redis 未初始化該商品庫存 (-1)，則從資料庫載入最新庫存至 Redis 並重新嘗試扣減。
       - 若庫存不足 (-2)，則直接回傳 400 Bad Request。
    3. 預扣成功後，產出唯一點單序號 (order_sn)。
    4. 將訂單事件非同步發送至 Kafka 佇列中 (削峰填谷)，以利背景 Consumer 任務非同步消費寫入資料庫。
       - 若 Kafka 發送失敗，執行庫存補償機制（增加 Redis 快取庫存）以防少賣，並回傳 500。
    5. 立即回傳 PENDING 狀態給用戶，極速回應，提升高併發吞吐量。
    """
    product_id = order_in.product_id
    quantity = order_in.quantity

    # 1. 查詢商品並確認單價
    stmt = select(Product).where(Product.id == product_id)
    product = (await db.execute(stmt)).scalar_one_or_none()
    if not product:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"商品不存在 (ID: {product_id})"
        )
        
    price = product.price
    total_amount = price * Decimal(quantity)
    
    # 2. 呼叫 Redis Lua 腳本預扣庫存
    result = await redis_service.pre_deduct_stock(
        product_id=product_id,
        quantity=quantity
    )
    
    # 2.1 處理快取未初始化 (-1) 的情況：進行 On-Demand 熱載入
    if result == -1:
        product_key = f"product:stock:{product_id}"
        logger.info(f"Redis 商品庫存未初始化，開始從 DB 載入商品庫存。商品 ID: {product_id}, 資料庫庫存: {product.stock}")
        # 採用 setnx 寫入 Redis，以防止多個 API 請求併發載入造成覆寫衝突
        await redis_service.client.setnx(product_key, product.stock)
        
        # 載入後重試預扣庫存
        result = await redis_service.pre_deduct_stock(
            product_id=product_id,
            quantity=quantity
        )
        
    # 2.2 處理扣減異常結果
    if result == -2:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="商品庫存不足，已被搶購一空"
        )
    elif result == -1:
        # 重試後依然為 -1，代表 Redis 有異常
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Redis 庫存快取初始化失敗"
        )
        
    # 3. 預扣成功，更新 Redis 庫存指標，並生成唯一訂單序號
    REDIS_STOCK_GAUGE.labels(product_id=product_id).set(result)
    # 格式：ORD-時戳-UUID後8碼
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    unique_suffix = uuid.uuid4().hex[:8].upper()
    order_sn = f"ORD-{timestamp}-{unique_suffix}"
    
    # 4. 發送點單事件到 Kafka 主題中進行削峰填谷
    message = "點單已受理，正在排隊處理中"
    try:
        await kafka_service.send_order_event(
            order_sn=order_sn,
            product_id=product_id,
            quantity=quantity,
            channel=order_in.channel.value,
            price=price,
            total_amount=total_amount
        )
    except Exception as kafka_error:
        logger.warning(
            f"發送訂單事件至 Kafka 失敗: {kafka_error}，"
            f"啟用降級機制，寫入本地 Outbox 暫存表。商品 ID: {product_id}"
        )
        # 降級處理：同步寫入 PostgreSQL 的 outbox_events 暫存表，狀態為 PENDING
        try:
            outbox_event = OutboxEvent(
                order_sn=order_sn,
                product_id=product_id,
                quantity=quantity,
                price=price,
                total_amount=total_amount,
                channel=order_in.channel.value,
                status="PENDING"
            )
            db.add(outbox_event)
            await db.commit()
            message = "點單已受理 (系統繁忙，排隊處理可能稍有延遲)"
        except Exception as db_error:
            # 最底線防禦：若資料庫也寫不進去（極端崩潰），才執行 Redis 快取補償回退
            logger.critical(
                f"本地降級寫入 Outbox 失敗: {db_error}，"
                f"開始進行 Redis 預扣庫存補償釋放。"
            )
            product_key = f"product:stock:{product_id}"
            new_redis_stock = await redis_service.client.incrby(product_key, quantity)
            REDIS_STOCK_GAUGE.labels(product_id=product_id).set(new_redis_stock)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="發送點單與本地降級皆失敗，服務暫時不可用，庫存已釋放"
            )
        
    # 5. 回傳接單成功響應 (PENDING)
    return OrderResponse(
        order_sn=order_sn,
        status=OrderStatus.PENDING,
        price=price,
        total_amount=total_amount,
        message=message
    )

@router.post(
    "/initialize-stock/{product_id}",
    status_code=status.HTTP_200_OK,
    summary="初始化商品在 Redis 中的快取庫存"
)
async def initialize_product_stock(
    product_id: int,
    stock: int = Query(..., description="要注入 Redis 的庫存數量", ge=0),
    db: AsyncSession = Depends(get_db_session)
):
    """
    管理工具 API：將 PostgreSQL 資料庫的商品庫存數載入並初始化至 Redis 快取中，
    做為開啟搶購活動的標誌。
    """
    if not redis_service.client:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Redis 服務不可用"
        )

    # 驗證該商品在資料庫中是否存在
    product = (await db.execute(
        select(Product).where(Product.id == product_id)
    )).scalar_one_or_none()

    if not product:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"找不到指定的商品 (ID: {product_id})，初始化失敗"
        )

    # 將庫存鍵值設定至 Redis
    redis_key = f"product:stock:{product_id}"
    await redis_service.client.set(redis_key, stock)
    REDIS_STOCK_GAUGE.labels(product_id=product_id).set(stock)
    
    return {
        "message": f"成功初始化商品快取庫存 [ID: {product_id}]",
        "redis_key": redis_key,
        "stock": stock
    }

@router.post(
    "/{order_sn}/pay", 
    response_model=OrderResponse, 
    summary="模擬支付與釋放庫存 API"
)
async def pay_order(
    order_sn: str,
    payment_success: bool = Query(True, description="是否模擬支付成功"),
    db: AsyncSession = Depends(get_db_session)
):
    """
    模擬金流支付 API。
    
    業務邏輯流程：
    1. 查詢 PostgreSQL 中是否存在該 `order_sn` 的訂單。若無，回傳 404 (說明訂單尚未由背景 Worker 寫入或不存在)。
    2. 檢查訂單狀態是否為 PENDING。若非 PENDING (例如已是 PAID 或 CANCELLED)，回傳 400。
    3. 若支付成功：
       - 更新訂單狀態為 PAID。
       - commit。
    4. 若支付失敗 / 取消：
       - 更新訂單狀態為 CANCELLED。
       - **釋放 PostgreSQL 實體庫存**：原子性更新 `Product` 庫存 (stock = stock + quantity)。
       - **釋放 Redis 快取庫存**：調用 `redis_service.client.incrby` 將預扣的快取庫存加回，防止超賣造成的少賣。
       - commit。
    5. 回傳更新後的訂單資訊。
    """
    # 1. 查詢訂單與商品關聯
    stmt = select(Order).where(Order.order_sn == order_sn)
    order = (await db.execute(stmt)).scalar_one_or_none()
    if not order:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="訂單不存在或還在排隊處理中，請稍候重試"
        )
        
    if order.status != OrderStatus.PENDING:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"訂單目前狀態為 {order.status.value}，無法進行付款"
        )
        
    if payment_success:
        order.status = OrderStatus.PAID
        message = "訂單付款成功，廚房製作中"
        ORDERS_COUNT_TOTAL.labels(status="PAID").inc()
    else:
        order.status = OrderStatus.CANCELLED
        message = "訂單付款失敗或手動取消，庫存已釋放"
        ORDERS_COUNT_TOTAL.labels(status="CANCELLED").inc()
        
        # 4.1 釋放 PostgreSQL 實體庫存 (原子更新)
        update_stmt = (
            update(Product)
            .where(Product.id == order.product_id)
            .values(stock=Product.stock + order.quantity)
        )
        await db.execute(update_stmt)
        
        # 4.2 釋放 Redis 快取庫存 (若 Redis 連線可用)
        if redis_service.client:
            product_key = f"product:stock:{order.product_id}"
            new_redis_stock = await redis_service.client.incrby(product_key, order.quantity)
            REDIS_STOCK_GAUGE.labels(product_id=order.product_id).set(new_redis_stock)
            
    await db.commit()
    await db.refresh(order)
    
    return OrderResponse(
        order_sn=order.order_sn,
        status=order.status,
        price=order.price,
        total_amount=order.total_amount,
        message=message
    )
