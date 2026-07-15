import asyncio
import redis
from sqlalchemy import select, func
from app.db.session import async_session_maker
from app.models.product import Product
from app.models.order import Order, OrderStatus

async def verify_perf_consistency():
    """
    對帳驗證腳本。
    比較壓測後 Redis 快取、PostgreSQL 商品實體庫存與 PENDING 訂單總數，
    驗證高併發下的最終一致性與防超賣/防漏賣。
    """
    # 1. 讀取 Redis 剩餘快取庫存
    r = redis.Redis(host="localhost", port=6380, db=0, decode_responses=True)
    redis_stock = r.get("product:stock:1")
    if redis_stock is None:
        print("[錯誤] Redis 中無商品 1 的庫存紀錄")
        return
    redis_stock = int(redis_stock)
    
    # 2. 讀取 PostgreSQL 實體庫存與訂單紀錄
    async with async_session_maker() as db:
        product = (await db.execute(select(Product).where(Product.id == 1))).scalar_one()
        
        # 成功接單商品數量加總 (狀態為 PENDING)
        stmt_success = select(func.sum(Order.quantity)).where(
            Order.product_id == 1, 
            Order.status == OrderStatus.PENDING
        )
        success_quantity = (await db.execute(stmt_success)).scalar() or 0
        
        # 因實體庫存不足被取消的訂單商品加總 (狀態為 CANCELLED)
        stmt_cancelled = select(func.sum(Order.quantity)).where(
            Order.product_id == 1, 
            Order.status == OrderStatus.CANCELLED
        )
        cancelled_quantity = (await db.execute(stmt_cancelled)).scalar() or 0

        # 資料庫中建立的總訂單筆數 (含成功與取消)
        stmt_count = select(func.count(Order.id)).where(Order.product_id == 1)
        order_count = (await db.execute(stmt_count)).scalar() or 0

    # 3. 對帳數據分析
    redis_deducted = 1000 - redis_stock
    pg_deducted = 1000 - product.stock

    print("\n==============================================")
    print("           壓測結果對帳報告")
    print("==============================================")
    print(f"商品原始上架庫存  : 1000")
    print(f"Redis 剩餘快取庫存: {redis_stock}")
    print(f"PostgreSQL 實體庫存: {product.stock}")
    print(f"成功下單商品總量  : {success_quantity}")
    print(f"庫存不足取消商品量: {cancelled_quantity}")
    print(f"建立訂單總筆數    : {order_count} 筆")
    print("----------------------------------------------")
    print(f"Redis 快取扣減量  : {redis_deducted}")
    print(f"PostgreSQL 實體扣量: {pg_deducted}")
    print(f"資料庫成功建立量  : {success_quantity}")
    print("==============================================")
    
    # 一致性檢查
    if redis_deducted == pg_deducted == success_quantity:
        print("[成功] 一致性驗證：成功！快取扣減、實體扣減與訂單加總 100% 一致。")
        print("系統防禦成功：在高併發下無任何超賣 (Overselling) 與漏賣！")
    else:
        print("[失敗] 一致性驗證：失敗！快取、實體庫存與訂單數不匹配，請檢查併發衝突處理！")
    print("==============================================")

if __name__ == "__main__":
    asyncio.run(verify_perf_consistency())
