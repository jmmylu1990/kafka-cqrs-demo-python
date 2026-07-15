from fastapi import APIRouter, Depends, Query, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import get_db_session
from app.schemas.order import OrderCreate, OrderResponse
from app.services.order_service import order_service

router = APIRouter()


@router.post(
    "/", 
    response_model=OrderResponse, 
    status_code=status.HTTP_202_ACCEPTED,
    summary="搶購點單 API (非同步削峰)"
)
async def create_order(
    order_in: OrderCreate,
    db: AsyncSession = Depends(get_db_session)
):
    """
    高併發秒殺搶購 API (非同步接單模式)。
    職責僅為調度傳輸層請求與響應，業務邏輯完全委託給 order_service。
    """
    return await order_service.create_order(order_in, db)


@router.post(
    "/initialize-stock/{product_id}",
    status_code=status.HTTP_200_OK,
    summary="初始化商品在 Redis 中的快取庫存"
)
async def initialize_product_stock(
    product_id: int,
    stock: int = Query(..., description="要注入 Redis 的庫存數量", ge=0),
    db: AsyncSession = Depends(get_db_session)
):
    """
    管理工具 API：初始化商品快取庫存，完全委託給 order_service。
    """
    return await order_service.initialize_stock(product_id, stock, db)


@router.post(
    "/{order_sn}/pay", 
    response_model=OrderResponse, 
    summary="模擬支付與釋放庫存 API"
)
async def pay_order(
    order_sn: str,
    payment_success: bool = Query(True, description="是否模擬支付成功"),
    db: AsyncSession = Depends(get_db_session)
):
    """
    模擬金流支付 API。完全委託給 order_service。
    """
    return await order_service.pay_order(order_sn, payment_success, db)
