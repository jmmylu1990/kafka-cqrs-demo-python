import asyncio
import logging
from sqlalchemy import select
from app.db.session import async_session_maker
from app.models.product import Product
from app.services.redis_service import redis_service
from app.services.metrics import REDIS_STOCK_GAUGE

logger = logging.getLogger(__name__)

class StockReconciliationWorker:
    """
    背景定期庫存對帳與自動補償服務。
    
    定時掃描資料庫中的所有商品，並比對 Redis 快取庫存。
    以 PostgreSQL 實體資料庫做為真實來源 (Source of Truth)，
    若偵測到不一致，自動覆寫並修正 Redis 快取以達到資料的最終一致性。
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
                logger.info("啟動定期庫存一致性對帳任務...")
                try:
                    await self.reconcile_stocks()
                except Exception as e:
                    logger.error(f"執行庫存對帳任務時發生錯誤: {e}", exc_info=True)
        except asyncio.CancelledError:
            logger.info("對帳背景任務收到取消信號，停止執行。")

    async def reconcile_stocks(self):
        """
        執行對帳的核心邏輯。
        """
        # 確保 Redis 連線就緒
        if not redis_service.client:
            logger.warning("Redis 服務尚未就緒，跳過本次對帳。")
            return

        async with async_session_maker() as db:
            # 1. 取得 PostgreSQL 中所有商品
            stmt = select(Product)
            products = (await db.execute(stmt)).scalars().all()

            for product in products:
                redis_key = f"product:stock:{product.id}"
                
                # 2. 取得 Redis 中的商品快取庫存數
                redis_stock = await redis_service.client.get(redis_key)
                
                # 若 Redis Key 不存在，代表此商品尚未開啟搶購活動（或快取未初始化），對帳任務主動跳過
                if redis_stock is None:
                    continue

                redis_stock = int(redis_stock)
                db_stock = product.stock
                
                # 更新 Redis 庫存監控指標
                REDIS_STOCK_GAUGE.labels(product_id=product.id).set(redis_stock)

                # 3. 進行對帳比對
                if redis_stock != db_stock:
                    logger.warning(
                        f"⚠️ 偵測到庫存不一致！商品 ID: {product.id}, "
                        f"PostgreSQL 實體庫存: {db_stock}, Redis 快取庫存: {redis_stock}。"
                        f"開始進行快取庫存自動補償修正..."
                    )
                    
                    # 4. 以 PostgreSQL 為主進行快取資料修正覆寫
                    await redis_service.client.set(redis_key, db_stock)
                    REDIS_STOCK_GAUGE.labels(product_id=product.id).set(db_stock)
                    logger.info(f"✅ 商品 ID: {product.id} 快取庫存已成功補償修正為 {db_stock}。")

# 全域單例對帳服務物件
stock_reconciliation_worker = StockReconciliationWorker()
