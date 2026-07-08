from fastapi import APIRouter
from app.config import settings

router = APIRouter()

@router.get("/health")
async def health_check():
    """
    系統健康檢查 API。
    第一階段初步回傳應用程式名稱與環境，後續會在此加入資料庫探針。
    """
    return {
        "status": "healthy",
        "app_name": settings.APP_NAME,
        "environment": settings.ENV
    }
