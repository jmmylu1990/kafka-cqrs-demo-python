import asyncio
import logging
from decimal import Decimal
import redis
from sqlalchemy import select, delete
from app.db.session import async_session_maker, engine
from app.models.product import Product
from app.models.order import Order
from app.db.base import Base

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

async def seed_performance_data():
    """
    壓測資料初始化腳本。
    於 PostgreSQL 及 Redis 中設定商品 ID 1 的庫存為 1000，並清空歷史訂單。
    """
    logger.info("開始初始化壓測資料...")
    
    # 1. 確保 PostgreSQL 資料表已建立
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        
    # 2. 寫入 / 更新 PostgreSQL 中的商品 ID 1 庫存
    async with async_session_maker() as db:
        # 清空既有訂單以利壓測統計
        await db.execute(delete(Order))
        
        stmt = select(Product).where(Product.id == 1)
        product = (await db.execute(stmt)).scalar_one_or_none()
        
        if not product:
            logger.info("PostgreSQL 中無 ID 1 商品，正在建立新商品...")
            product = Product(
                id=1,
                name="秒殺極品和牛堡",
                description="壓測專用限量秒殺商品",
                price=Decimal("299.00"),
                stock=1000
            )
            db.add(product)
        else:
            logger.info(f"PostgreSQL 中已存在商品，更新實體庫存至 1000。原庫存: {product.stock}")
            product.stock = 1000
            
        await db.commit()
        logger.info("PostgreSQL 商品與訂單初始化完成。")

    # 3. 初始化 Redis 快取庫存
    try:
        # decode_responses=True 便於直接讀取 str 類型的庫存數
        r = redis.Redis(host="localhost", port=6380, db=0, decode_responses=True)
        redis_key = "product:stock:1"
        r.set(redis_key, 1000)
        cached_stock = r.get(redis_key)
        logger.info(f"Redis 商品快取初始化完成。Key: {redis_key}, 快取庫存: {cached_stock}")
    except redis.exceptions.ConnectionError as e:
        logger.error(f"Redis 連線失敗，請確保 Redis 容器已正常啟動！錯誤: {e}")
        raise e

    logger.info("壓測資料初始化成功！")

if __name__ == "__main__":
    asyncio.run(seed_performance_data())
