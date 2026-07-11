from app.db.base import Base
from app.models.product import Product

# 統一導出以利 Alembic 的 target_metadata 進行自動追蹤與偵測
__all__ = ["Base", "Product"]
