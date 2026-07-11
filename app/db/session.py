from collections.abc import AsyncGenerator
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from app.config import settings

# 依據環境變數動態決定要連線到正式/開發資料庫還是測試資料庫
db_url = settings.TEST_DATABASE_URL if settings.ENV == "testing" else settings.DATABASE_URL

# 建立異步資料庫引擎，並進行高併發連線池調優
# 這些設定值直接對應 iCHEF 面試核心的 CS 基礎（連線池防禦與資源調優）
engine = create_async_engine(
    db_url,
    echo=settings.DEBUG,          # Debug 模式下輸出 SQL 語句以利偵錯
    pool_size=20,                 # 連線池常駐的最大連線數 (Production 調優)
    max_overflow=10,              # 當連線池爆滿時，額外允許建立的最大連線數 (應付瞬時尖峰流量)
    pool_recycle=1800,            # 每 30 分鐘自動回收並重建連線，防止 idle timeout 被防火牆或資料庫主動斷開
    pool_pre_ping=True,           # 每次從連線池借用連線前，發送輕量探針 (Ping) 驗證連線健康度，避免斷線時丟出錯誤
)

# 建立 Session 工廠，用於產出 AsyncSession
# expire_on_commit=False 是 ORM 異步模式的標準要求，防止 commit 後存取屬性觸發隱式同步查詢
async_session_maker = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
)

# 異步 Session 生命週期管理 (FastAPI 依賴注入)
async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """
    FastAPI 路由的 Dependency Injection 函式。
    
    使用 async with 語意確保：
    1. 在 API 請求進入時建立一個乾淨的 AsyncSession。
    2. 請求處理完畢後，不論成功或丟出 Exception，連線都會被自動且安全地釋放回連線池，避免連線洩漏 (Connection Leak)。
    """
    async with async_session_maker() as session:
        yield session
