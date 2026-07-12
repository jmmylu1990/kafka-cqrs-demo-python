import pytest
from httpx import AsyncClient

@pytest.mark.asyncio
async def test_health_check_api(client: AsyncClient):
    """
    測試 FastAPI 健康檢查 API。
    確保：
    1. HTTP 狀態碼回傳 200。
    2. 資料庫探針檢測正常，回傳 "database": "healthy"。
    3. 設定載入正常，包含 app_name 與 environment。
    """
    response = await client.get("/health")
    assert response.status_code == 200
    
    data = response.json()
    assert data["status"] == "healthy"
    assert data["database"] == "healthy"
    assert "app_name" in data
    assert "environment" in data
