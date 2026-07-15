import asyncio
import logging
from app.services.order_service import order_service

logger = logging.getLogger(__name__)


class OutboxPublisherWorker:
    """
    本地 Outbox 事件重送背景 Worker。
    職責僅為維護週期性重試排程，實際重送與狀態更新完全委託給 order_service。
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
                    await order_service.publish_pending_outbox_events()
                except Exception as e:
                    logger.error(f"執行 Outbox 重發任務時發生錯誤: {e}", exc_info=True)
        except asyncio.CancelledError:
            logger.info("Outbox 背景任務收到取消信號，停止執行。")


    async def publish_pending_events(self) -> None:
        """
        對外曝露的重送介面，委託給 order_service 處理。
        """
        await order_service.publish_pending_outbox_events()


# 全域單例背景 Worker 物件
outbox_publisher_worker = OutboxPublisherWorker()
