import asyncio
import json
import logging
from decimal import Decimal
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaConnectionError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError

from app.config import settings
from app.db.session import async_session_maker
from app.models.product import Product
from app.models.order import Order, OrderChannel, OrderStatus
from app.services.metrics import ORDERS_COUNT_TOTAL

logger = logging.getLogger(__name__)

class OrderConsumerWorker:
    """
    背景訂單處理 Worker，非同步訂閱 Kafka 的訂單事件。
    將訂單資料持久化寫入 PostgreSQL，並原子性地扣減實體商品庫存。
    """
    def __init__(self):
        self.consumer: AIOKafkaConsumer | None = None
        self.task: asyncio.Task | None = None
        self.is_running = False

    async def start(self):
        """
        啟動 Kafka 消費者背景協程任務。
        """
        self.is_running = True
        self.consumer = AIOKafkaConsumer(
            settings.KAFKA_TOPIC,
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            group_id="order_worker_group",
            auto_offset_reset="earliest",
            value_deserializer=lambda m: json.loads(m.decode("utf-8"))
        )
        try:
            await self.consumer.start()
            logger.info("AIOKafkaConsumer 啟動成功，開始監聽訂單事件...")
        except KafkaConnectionError as e:
            logger.error(f"Kafka Consumer 連線失敗: {e}")
            raise e

        # 啟動非同步背景迴圈任務
        self.task = asyncio.create_task(self._consume_loop())

    async def stop(self):
        """
        優雅停止 Kafka 消費者，並取消背景處理任務。
        """
        self.is_running = False
        if self.consumer:
            logger.info("正在停止 AIOKafkaConsumer...")
            await self.consumer.stop()
            logger.info("AIOKafkaConsumer 停止完成")
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
            logger.info("背景 Consumer 任務已取消")

    async def _consume_loop(self):
        """
        消費訊息的無窮迴圈，負責持續拉取訊息。
        """
        try:
            async for msg in self.consumer:
                if not self.is_running:
                    break
                event = msg.value
                logger.info(f"收到訂單事件: {event}")
                try:
                    await self.process_order_event(event)
                except Exception as e:
                    logger.error(f"處理訂單事件失敗 [order_sn: {event.get('order_sn')}]: {e}", exc_info=True)
        except asyncio.CancelledError:
            logger.info("Consumer 迴圈收到取消信號，停止執行。")
        except Exception as e:
            logger.error(f"Consumer 迴圈發生未預期錯誤: {e}", exc_info=True)

    async def process_order_event(self, event: dict):
        """
        處理單一訂單事件。
        實作等冪性去重、原子性實體庫存扣減與訂單寫入。
        """
        order_sn = event["order_sn"]
        product_id = event["product_id"]
        quantity = event["quantity"]
        price = Decimal(event["price"])
        total_amount = Decimal(event["total_amount"])
        channel = OrderChannel(event["channel"])

        # 使用獨立的 Session，確保交易的原子性與獨立性
        async with async_session_maker() as db:
            try:
                # 1. 第一道防線：應用層等冪性檢查 (Select before Insert)
                stmt = select(Order).where(Order.order_sn == order_sn)
                existing_order = (await db.execute(stmt)).scalar_one_or_none()
                if existing_order:
                    logger.warning(f"訂單事件重複消費，已安全略過 [order_sn: {order_sn}]")
                    return

                # 2. 第二道防線：進行原子性的 PostgreSQL 實體庫存扣減 (防止並發更新時的覆寫衝突，且驗證剩餘庫存)
                update_stmt = (
                    update(Product)
                    .where(Product.id == product_id, Product.stock >= quantity)
                    .values(stock=Product.stock - quantity)
                )
                result = await db.execute(update_stmt)
                
                # 2.1 實體庫存扣減失敗處理 (如庫存不足或商品已被刪除)
                if result.rowcount == 0:
                    logger.critical(
                        f"PostgreSQL 實體庫存扣減失敗！庫存不足或商品不存在 [order_sn: {order_sn}, product_id: {product_id}, quantity: {quantity}]"
                    )
                    # 建立一筆狀態為 CANCELLED 的訂單記錄異常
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

                # 3. 庫存扣減成功，寫入訂單資料表 (狀態預設為 PENDING，後續由金流模組更新)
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
                # 3.1 唯一約束底線防線：捕獲併發產生的唯一鍵衝突，自動回滾整個交易
                await db.rollback()
                logger.warning(f"偵測到資料庫併發寫入唯一鍵衝突，訂單已安全去重 [order_sn: {order_sn}]")

# 全域單例背景 Worker 物件
order_consumer_worker = OrderConsumerWorker()
