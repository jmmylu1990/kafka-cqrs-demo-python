import logging
from redis.asyncio import Redis, from_url
from redis.exceptions import ConnectionError

logger = logging.getLogger(__name__)

# ==============================================================================
# Redis Lua 預扣庫存指令腳本。
# 
# 為什麼在高併發搶購中使用 Lua 腳本而非一般 Redis 指令或事務 (MULTI/EXEC)？
# 1. 原子性 (Atomicity)：Redis 執行 Lua 腳本時是單執行緒阻塞的。這保證了
#    「查詢庫存 -> 判斷庫存是否充足 -> 扣減庫存」三個指令合併為一個不可分割的操作，
#    完全杜絕並行執行導致的超賣 (Overselling)。
# 2. 減少網路往返 (Reduce RTT)：將多次 Redis 連線請求打包成一次傳送，提升併發輸送量。
# ==============================================================================
LUA_PRE_DECR_STOCK = """
local key = KEYS[1]
local quantity = tonumber(ARGV[1])

-- 1. 取得商品目前在 Redis 中的快取庫存數
local current_stock = redis.call('get', key)
if not current_stock then
    return -1 -- 錯誤代碼 -1：代表商品庫存尚未在 Redis 中初始化
end

current_stock = tonumber(current_stock)

-- 2. 判斷剩餘庫存量是否足夠本次扣減
if current_stock < quantity then
    return -2 -- 錯誤代碼 -2：代表快取庫存不足
end

-- 3. 庫存充足，執行原子減量
redis.call('decrby', key, quantity)
return 1 -- 回傳 1：代表扣減成功
"""

class RedisService:
    """
    非同步 Redis 連線服務，負責原子性的 Lua 庫存預扣管理。
    """
    def __init__(self):
        self.client: Redis | None = None
        self._stock_script = None

    async def initialize(self, redis_url: str):
        """
        初始化 Redis 連線池與載入 Lua 腳本。
        """
        logger.info(f"正在建立 Redis 連線池，目標網址: {redis_url}")
        
        # decode_responses=True 會自動將 Redis 回傳的 bytes 轉換成 Python str，方便後續比對與轉型
        self.client = from_url(redis_url, decode_responses=True)
        
        # 向 Redis 註冊 Lua 腳本，Redis 會對腳本進行 SHA 快取並回傳 Script 物件，以利後續以 evalsha 呼叫提升效能
        self._stock_script = self.client.register_script(LUA_PRE_DECR_STOCK)
        
        # 測試連線是否健全
        try:
            await self.client.ping()
            logger.info("Redis 連線測試成功 (PING - PONG 正常)")
        except ConnectionError as e:
            logger.error(f"Redis 連線失敗: {e}")
            raise e

    async def close(self):
        """
        優雅關閉 Redis 連線池，釋放資源。
        """
        if self.client:
            logger.info("正在關閉 Redis 連線池...")
            await self.client.close()
            logger.info("Redis 連線池關閉完成")

    async def pre_deduct_stock(self, product_id: int, quantity: int) -> int:
        """
        執行原子性預扣商品庫存。
        
        :param product_id: 商品 ID
        :param quantity: 搶購數量
        :return: 
            1: 扣減成功
           -1: 商品庫存未在 Redis 中初始化
           -2: 庫存不足
        """
        if not self.client or not self._stock_script:
            raise RuntimeError("RedisService 尚未初始化，請先呼叫 initialize()")
            
        product_key = f"product:stock:{product_id}"
        
        # 呼叫註冊好的 Lua 腳本，KEYS 傳入產品 Key，ARGV 傳入欲扣減之數量
        result = await self._stock_script(keys=[product_key], args=[quantity])
        return int(result)

# 全域單例服務物件
redis_service = RedisService()
