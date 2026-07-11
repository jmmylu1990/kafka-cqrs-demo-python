from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
from app.config import settings
from app.db.session import get_db_session

router = APIRouter()

@router.get("/health")
async def health_check(db: AsyncSession = Depends(get_db_session)):
    """
    系統健康檢查 API。
    會向 PostgreSQL 發送一個非同步的 ping (SELECT 1) 探針，確保資料庫連線健全。
    """
    try:
        # 發送輕量探針，確保資料庫連線正常運作
        await db.execute(text("SELECT 1"))
        db_status = "healthy"
    except Exception as e:
        # 連線失效時回傳 HTTP 503 服務不可用
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Database connection failed: {str(e)}"
        )

    return {
        "status": "healthy",
        "app_name": settings.APP_NAME,
        "environment": settings.ENV,
        "database": db_status
    }
