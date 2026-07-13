from fastapi import APIRouter
from app.api.endpoints import health, orders

api_router = APIRouter()
api_router.include_router(health.router, tags=["monitoring"])
api_router.include_router(orders.router, prefix="/orders", tags=["orders"])
