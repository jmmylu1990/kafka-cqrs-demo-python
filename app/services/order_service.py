from datetime import datetime, timezone
import uuid
import logging
from decimal import Decimal
from fastapi import HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError

from app.db.session import async_session_maker
from app.models.product import Product
from app.models.order import Order, OrderChannel, OrderStatus
from app.models.outbox import OutboxEvent
from app.schemas.order import OrderCreate, OrderResponse
from app.services.redis_service import RedisService, redis_service
from app.services.kafka_service import KafkaService, kafka_service
from app.services.metrics import (
    REDIS_STOCK_GAUGE,
    OUTBOX_PENDING_GAUGE,
    ORDERS_COUNT_TOTAL,
)

logger = logging.getLogger(__name__)


class OrderService:
    """
    核心秒殺與點單業務服務層。
    符合 SOLID 原則中的 SRP (單一職責) 與 DIP (依賴倒置)，將業務與資料庫事務從控制器與排程器中抽離。
    """
    def __init__(self, redis_svc: RedisService, kafka_svc: KafkaService):
        self.redis_service = redis_svc
        self.kafka_service = kafka_svc

    # ==========================================
    # 1. 搶購點單 API 業務邏輯 (API Router)
    # ==========================================
    async def create_order(self, order_in: OrderCreate, db: AsyncSession) -> OrderResponse:
        product_id = order_in.product_id
        quantity = order_in.quantity

        # 1. 查詢商品與價格確認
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
        result = await self.redis_service.pre_deduct_stock(
            product_id=product_id,
            quantity=quantity
        )
        
        # 2.1 處理快取未初始化 (-1) 的情況：進行 On-Demand 熱載入
        if result == -1:
            product_key = f"product:stock:{product_id}"
            logger.info(f"Redis 商品庫存未初始化，開始從 DB 載入商品庫存。商品 ID: {product_id}, 資料庫庫存: {product.stock}")
            await self.redis_service.client.setnx(product_key, product.stock)
            
            # 載入後重試預扣庫存
            result = await self.redis_service.pre_deduct_stock(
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
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Redis 庫存快取初始化失敗"
            )
            
        # 3. 預扣成功，更新 Redis 庫存指標，並生成唯一訂單序號
        REDIS_STOCK_GAUGE.labels(product_id=product_id).set(result)
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
        unique_suffix = uuid.uuid4().hex[:8].upper()
        order_sn = f"ORD-{timestamp}-{unique_suffix}"
        
        # 4. 發送點單事件到 Kafka 主題中進行削峰填谷
        message = "點單已受理，正在排隊處理中"
        try:
            await self.kafka_service.send_order_event(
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
            # 降級處理：同步寫入 PostgreSQL 的 outbox_events 暫存表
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
                new_redis_stock = await self.redis_service.client.incrby(product_key, quantity)
                REDIS_STOCK_GAUGE.labels(product_id=product_id).set(new_redis_stock)
                raise HTTPException(
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    detail="發送點單與本地降級皆失敗，服務暫時不可用，庫存已釋放"
                )
            
        return OrderResponse(
            order_sn=order_sn,
            status=OrderStatus.PENDING,
            price=price,
            total_amount=total_amount,
            message=message
        )

    # ==========================================
    # 2. 管理工具：快取庫存初始化 (API Router)
    # ==========================================
    async def initialize_stock(self, product_id: int, stock: int, db: AsyncSession) -> dict:
        if not self.redis_service.client:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Redis 服務不可用"
            )

        product = (await db.execute(
            select(Product).where(Product.id == product_id)
        )).scalar_one_or_none()

        if not product:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"找不到指定的商品 (ID: {product_id})，初始化失敗"
            )

        redis_key = f"product:stock:{product_id}"
        await self.redis_service.client.set(redis_key, stock)
        REDIS_STOCK_GAUGE.labels(product_id=product_id).set(stock)
        
        return {
            "message": f"成功初始化商品快取庫存 [ID: {product_id}]",
            "redis_key": redis_key,
            "stock": stock
        }

    # ==========================================
    # 3. 模擬支付與庫存回退 (API Router)
    # ==========================================
    async def pay_order(self, order_sn: str, payment_success: bool, db: AsyncSession) -> OrderResponse:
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
            
            # PostgreSQL 實體庫存回退 (原子更新)
            update_stmt = (
                update(Product)
                .where(Product.id == order.product_id)
                .values(stock=Product.stock + order.quantity)
            )
            await db.execute(update_stmt)
            
            # Redis 快取庫存回退 (若 Redis 連線可用)
            if self.redis_service.client:
                product_key = f"product:stock:{order.product_id}"
                new_redis_stock = await self.redis_service.client.incrby(product_key, order.quantity)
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

    # ==========================================
    # 4. 消費與訂單寫入邏輯 (Order Consumer Worker)
    # ==========================================
    async def process_order_event(self, event: dict) -> None:
        order_sn = event["order_sn"]
        product_id = event["product_id"]
        quantity = event["quantity"]
        price = Decimal(event["price"])
        total_amount = Decimal(event["total_amount"])
        channel = OrderChannel(event["channel"])

        async with async_session_maker() as db:
            try:
                # 等冪性檢查 (Select before Insert)
                stmt = select(Order).where(Order.order_sn == order_sn)
                existing_order = (await db.execute(stmt)).scalar_one_or_none()
                if existing_order:
                    logger.warning(f"訂單事件重複消費，已安全略過 [order_sn: {order_sn}]")
                    return

                # 原子實體庫存扣減
                update_stmt = (
                    update(Product)
                    .where(Product.id == product_id, Product.stock >= quantity)
                    .values(stock=Product.stock - quantity)
                )
                result = await db.execute(update_stmt)
                
                # 實體庫存不足，訂單轉 CANCELLED
                if result.rowcount == 0:
                    logger.critical(
                        f"PostgreSQL 實體庫存扣減失敗！庫存不足或商品不存在 [order_sn: {order_sn}, product_id: {product_id}, quantity: {quantity}]"
                    )
                    new_order = Order(
                        order_sn=order_sn,
                        product_id=product_id,
                        quantity=quantity,
                        price=price,
                        total_amount=total_amount,
                        channel=channel,
                        status=OrderStatus.CANCELLED
                    )
                    db.add(new_order)
                    await db.commit()
                    ORDERS_COUNT_TOTAL.labels(status="CANCELLED").inc()
                    return

                # 扣減成功，寫入 PENDING 訂單
                new_order = Order(
                    order_sn=order_sn,
                    product_id=product_id,
                    quantity=quantity,
                    price=price,
                    total_amount=total_amount,
                    channel=channel,
                    status=OrderStatus.PENDING
                )
                db.add(new_order)
                await db.commit()
                logger.info(f"訂單非同步寫入成功 [order_sn: {order_sn}]")
                ORDERS_COUNT_TOTAL.labels(status="PENDING").inc()
                
            except IntegrityError:
                await db.rollback()
                logger.warning(f"偵測到資料庫併發寫入唯一鍵衝突，訂單已安全去重 [order_sn: {order_sn}]")

    # ==========================================
    # 5. 本地 Outbox 重發邏輯 (Outbox Publisher Worker)
    # ==========================================
    async def publish_pending_outbox_events(self) -> None:
        async with async_session_maker() as db:
            stmt = select(OutboxEvent).where(OutboxEvent.status == "PENDING").order_by(OutboxEvent.created_at)
            pending_events = (await db.execute(stmt)).scalars().all()

            # 更新 Outbox 指標
            OUTBOX_PENDING_GAUGE.set(len(pending_events))

            if not pending_events:
                return

            logger.info(f"發現 {len(pending_events)} 筆待重新投遞的 Outbox 事件，開始處理...")

            for event in pending_events:
                try:
                    await self.kafka_service.send_order_event(
                        order_sn=event.order_sn,
                        product_id=event.product_id,
                        quantity=event.quantity,
                        channel=event.channel,
                        price=event.price,
                        total_amount=event.total_amount
                    )
                    
                    # 投遞成功，直接刪除 Outbox 紀錄
                    await db.delete(event)
                    logger.info(f"Outbox 事件重送成功，已從本地刪除。訂單號: {event.order_sn}")
                    
                except Exception as ex:
                    # 失敗次數累加
                    event.retry_count += 1
                    logger.warning(
                        f"Outbox 事件重送失敗 [第 {event.retry_count} 次]: {ex}，"
                        f"訂單號: {event.order_sn}"
                    )
                    # 達 5 次改為死信狀態
                    if event.retry_count >= 5:
                        event.status = "FAILED_DEAD"
                        logger.critical(
                            f"[警告] Outbox 事件重送重試次數超限 (5次)！移入死信佇列(FAILED_DEAD)。"
                            f"訂單號: {event.order_sn}"
                        )
                    db.add(event)
            
            await db.commit()

    # ==========================================
    # 6. 定期庫存對帳邏輯 (Reconciliation Worker)
    # ==========================================
    async def reconcile_product_stocks(self) -> None:
        async with async_session_maker() as db:
            stmt = select(Product)
            products = (await db.execute(stmt)).scalars().all()

            for product in products:
                redis_key = f"product:stock:{product.id}"
                redis_stock = await self.redis_service.client.get(redis_key)
                
                if redis_stock is None:
                    continue

                redis_stock = int(redis_stock)
                db_stock = product.stock
                
                # 同步更新指標
                REDIS_STOCK_GAUGE.labels(product_id=product.id).set(redis_stock)

                # 比對對帳
                if redis_stock != db_stock:
                    logger.warning(
                        f"[警告] 偵測到庫存不一致！商品 ID: {product.id}, "
                        f"PostgreSQL 實體庫存: {db_stock}, Redis 快取庫存: {redis_stock}。"
                        f"開始進行快取庫存自動補償修正..."
                    )
                    await self.redis_service.client.set(redis_key, db_stock)
                    REDIS_STOCK_GAUGE.labels(product_id=product.id).set(db_stock)
                    logger.info(f"商品 ID: {product.id} 快取庫存已成功補償修正為 {db_stock}。")


# 導出全域單例物件
order_service = OrderService(redis_svc=redis_service, kafka_svc=kafka_service)
