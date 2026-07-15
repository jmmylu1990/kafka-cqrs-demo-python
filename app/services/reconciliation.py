import asyncio
import logging
from app.services.order_service import order_service

logger = logging.getLogger(__name__)


class StockReconciliationWorker:
    """
    背景定期庫存對帳與自動補償服務。
    職責僅為維護週期性對帳排程，實際資料核對與 Redis 覆寫修復完全委託給 order_service。
    """
    def __init__(self):
        self.task: asyncio.Task | None = None
        self.is_running = False

    async def start(self, interval_seconds: int = 30):
        """
        啟動背景定期對帳協程。
        """
        self.is_running = True
        self.task = asyncio.create_task(self._reconciliation_loop(interval_seconds))
        logger.info(f"StockReconciliationWorker 啟動成功，對帳週期：{interval_seconds} 秒。")

    async def stop(self):
        """
        優雅停止對帳背景任務。
        """
        self.is_running = False
        if self.task:
            logger.info("正在停止 StockReconciliationWorker...")
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
            logger.info("StockReconciliationWorker 已安全停止。")

    async def _reconciliation_loop(self, interval_seconds: int):
        """
        定期對帳背景無窮迴圈。
        """
        try:
            while self.is_running:
                await asyncio.sleep(interval_seconds)
                if not self.is_running:
                    break
                logger.info("啟動背景定期庫存比對對帳任務...")
                try:
                    await order_service.reconcile_product_stocks()
                except Exception as e:
                    logger.error(f"對帳伺服器處理異常: {e}", exc_info=True)
        except asyncio.CancelledError:
            logger.info("對帳背景任務已收到取消訊號並安全退出。")


    async def reconcile_stocks(self) -> None:
        """
        對外曝露的對帳介面，委託給 order_service 處理。
        """
        await order_service.reconcile_product_stocks()


# 全域單例對帳服務物件
stock_reconciliation_worker = StockReconciliationWorker()
