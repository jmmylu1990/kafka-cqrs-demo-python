import asyncio
from collections.abc import AsyncGenerator
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import async_sessionmaker, AsyncSession

# 1. 核心步驟：在導入任何資料庫連線模組前，強制將環境改為測試環境 (testing)
from app.config import settings
settings.ENV = "testing"

from app.db.base import Base
from app.db.session import engine, get_db_session
from app.main import app

@pytest_asyncio.fixture(scope="session", autouse=True)
async def setup_test_database():
    """
    自動化測試資料庫初始化。
    在測試套件啟動時自動於 test_flash_sale_db 中建立所有資料表；測試結束後全部銷毀。
    確保本地開發庫 (flash_sale_db) 不會受到測試污染。
    """
    # 測試開始前：一鍵建立所有資料表 (asyncpg 異步版)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        
    yield
    
    # 測試結束後：清空所有資料表，維持環境純淨
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        
    # 釋放連線池資源
    await engine.dispose()

@pytest_asyncio.fixture
async def db_session() -> AsyncGenerator[AsyncSession, None]:
    """
    提供各單元測試獨立的異步資料庫會話 (AsyncSession)。
    
    使用交易 (Transaction) 進行包裝，並在測試完成後自動執行「回滾 (Rollback)」，
    確保任何測試產生的資料都不會實體寫入測試資料庫，完美阻斷測試間的交互污染。
    """
    async with engine.connect() as connection:
        transaction = await connection.begin()
        async_session = async_sessionmaker(
            bind=connection,
            class_=AsyncSession,
            expire_on_commit=False
        )()
        
        yield async_session
        
        await async_session.close()
        await transaction.rollback()

@pytest_asyncio.fixture
async def client(db_session: AsyncSession) -> AsyncGenerator[AsyncClient, None]:
    """
    提供測試專用的非同步 HTTP 用戶端 (HTTPX AsyncClient)。
    使用 ASGITransport 橋接 FastAPI 應用，以適應新版 HTTPX 語法。
    """
    # 覆寫 FastAPI 的 get_db_session 依賴項
    async def _override_get_db_session():
        yield db_session
        
    app.dependency_overrides[get_db_session] = _override_get_db_session
    
    # 新版 httpx 要求使用 transport=ASGITransport(app=app) 代替舊版 app=app
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        yield ac
        
    # 測試結束後清除覆寫，防範污染後續的測試運作
    app.dependency_overrides.clear()
