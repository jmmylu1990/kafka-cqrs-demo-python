import asyncio
import logging
from sqlalchemy import select
from app.db.session import async_session_maker
from app.models.outbox import OutboxEvent
from app.services.kafka_service import kafka_service
from app.services.metrics import OUTBOX_PENDING_GAUGE

logger = logging.getLogger(__name__)

class OutboxPublisherWorker:
    """
    本地 Outbox 事件重送背景 Worker。
    
    定時掃描資料庫中狀態為 "PENDING" 的 Outbox 事件，
    並嘗試將其重新投遞至 Kafka 訊息佇列中。
    當投遞失敗次數大於或等於 5 次時，標記為 "FAILED_DEAD"（死信狀態），停止重試以待人工排查。
    """
    def __init__(self):
        self.task: asyncio.Task | None = None
        self.is_running = False

    async def start(self, interval_seconds: int = 5):
        """
        啟動背景重發事件協程。
        """
        self.is_running = True
        self.task = asyncio.create_task(self._publish_loop(interval_seconds))
        logger.info(f"OutboxPublisherWorker 啟動成功，重試間隔：{interval_seconds} 秒。")

    async def stop(self):
        """
        優雅停止重發背景任務。
        """
        self.is_running = False
        if self.task:
            logger.info("正在停止 OutboxPublisherWorker...")
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
            logger.info("OutboxPublisherWorker 已安全停止。")

    async def _publish_loop(self, interval_seconds: int):
        """
        定期發送背景無窮迴圈。
        """
        try:
            while self.is_running:
                await asyncio.sleep(interval_seconds)
                if not self.is_running:
                    break
                logger.debug("啟動本地 Outbox 事件重發掃描...")
                try:
                    await self.publish_pending_events()
                except Exception as e:
                    logger.error(f"執行 Outbox 重發任務時發生錯誤: {e}", exc_info=True)
        except asyncio.CancelledError:
            logger.info("Outbox 背景任務收到取消信號，停止執行。")

    async def publish_pending_events(self):
        """
        核心邏輯：撈出並重送 pending 狀態的 outbox 事件。
        """
        async with async_session_maker() as db:
            # 1. 撈出所有狀態為 PENDING 的事件 (依建立時間排序)
            stmt = select(OutboxEvent).where(OutboxEvent.status == "PENDING").order_by(OutboxEvent.created_at)
            pending_events = (await db.execute(stmt)).scalars().all()

            # 更新 Outbox 堆積指標
            OUTBOX_PENDING_GAUGE.set(len(pending_events))

            if not pending_events:
                return

            logger.info(f"發現 {len(pending_events)} 筆待重新投遞的 Outbox 事件，開始處理...")

            for event in pending_events:
                try:
                    # 2. 嘗試投遞至 Kafka
                    await kafka_service.send_order_event(
                        order_sn=event.order_sn,
                        product_id=event.product_id,
                        quantity=event.quantity,
                        channel=event.channel,
                        price=event.price,
                        total_amount=event.total_amount
                    )
                    
                    # 3. 投遞成功，直接刪除 Outbox 紀錄以維持 DB 乾淨與輕量
                    await db.delete(event)
                    logger.info(f"🎉 Outbox 事件重送成功，已從本地刪除。訂單號: {event.order_sn}")
                    
                except Exception as kafka_error:
                    # 4. 投遞失敗，累加重試次數
                    event.retry_count += 1
                    
                    if event.retry_count >= 5:
                        # 4.1 重試次數達到上限，轉入死信佇列 (DLQ 狀態)
                        event.status = "FAILED_DEAD"
                        logger.critical(
                            f"🚨 Outbox 事件重試投遞失敗已達 5 次！"
                            f"標記為 FAILED_DEAD (死信狀態) 以待人工排查。訂單號: {event.order_sn}, 錯誤: {kafka_error}"
                        )
                    else:
                        logger.warning(
                            f"⚠️ Outbox 事件重試投遞失敗 (第 {event.retry_count} 次)，"
                            f"將在下一輪重試。訂單號: {event.order_sn}, 錯誤: {kafka_error}"
                        )
                        
            # 同步將所有更新（刪除或狀態變更）寫回 PostgreSQL
            await db.commit()

# 全域單例事件重送 Worker
outbox_publisher_worker = OutboxPublisherWorker()
