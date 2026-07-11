from datetime import datetime
from decimal import Decimal
from sqlalchemy import String, Numeric, DateTime, func
from sqlalchemy.orm import Mapped, mapped_column
from app.db.base import Base

class Product(Base):
    """
    商品與實體庫存模型 (SQLAlchemy 2.0 宣告式對照)。
    
    此模型定義了餐廳販售的商品（例如「限量和牛堡」），並包含實體庫存的終極真相（Source of Truth）。
    """
    __tablename__ = "products"

    # 商品流水編號 (主鍵)
    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    
    # 商品名稱 (設有索引以加速查詢)
    name: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    
    # 商品描述
    description: Mapped[str | None] = mapped_column(String(255), nullable=True)
    
    # 商品價格
    # 為什麼使用 Numeric(10, 2) 而非 Float？
    # 避免二進位浮點數運算時產生的 IEEE 754 精度誤差，這是金融、零售與庫存管理系統的 CS 必備防禦常識。
    price: Mapped[Decimal] = mapped_column(Numeric(10, 2), nullable=False)
    
    # 實體庫存數量 (與 Redis 中的熱點庫存不同，此為寫入 PostgreSQL 的最終真實庫存)
    stock: Mapped[int] = mapped_column(default=0, nullable=False)
    
    # 建立時間與更新時間
    # 為什麼使用 DateTime(timezone=True)？
    # 強制資料庫儲存時區資訊，配合 server_default 的資料庫時間函數。在跨國分布式部署時，
    # 所有伺服器統一採用帶有時區感知 (Timezone-Aware) 的 UTC 時間，防止時間錯亂。
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), 
        server_default=func.now(), 
        nullable=False
    )
    
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), 
        server_default=func.now(), 
        onupdate=func.now(), 
        nullable=False
    )
