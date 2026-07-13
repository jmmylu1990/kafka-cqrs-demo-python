from datetime import datetime
from decimal import Decimal
from enum import Enum
from sqlalchemy import String, Integer, ForeignKey, DateTime, Numeric, func
from sqlalchemy.orm import Mapped, mapped_column, relationship
from app.db.base import Base
from app.models.product import Product

class OrderChannel(str, Enum):
    """
    訂單來源渠道。
    繼承 str 可以簡化 JSON 序列化與 Alembic 遷移中的字串儲存。
    """
    POS = "POS"                  # 現場 POS 點單
    WEB = "WEB"                  # 線上點餐網頁
    UBER_EATS = "UBER_EATS"      # Uber Eats 外送
    FOODPANDA = "FOODPANDA"      # Foodpanda 外送

class OrderStatus(str, Enum):
    """
    訂單生命週期狀態。
    """
    PENDING = "PENDING"          # 已接單，等待付款 (Redis 預扣完成)
    PAID = "PAID"                # 已付款，廚房製作中 (金流 Webhook 成功)
    PREPARING = "PREPARING"      # 餐點製作中
    SHIPPED = "SHIPPED"          # 外送員已取餐，配送中
    COMPLETED = "COMPLETED"      # 交易完成
    CANCELLED = "CANCELLED"      # 訂單已取消 (付款失敗或超時，釋放預扣庫存)

class Order(Base):
    """
    訂單資料表模型。
    
    具備 Production 級別的防禦性設計：
    - order_sn: 唯一訂單序號，由 Gateway 生成，設有唯一約束 (Unique Constraint) 與索引，
                用於保證背景 Worker 從 Kafka 消費時的「冪等性（Idempotency）去重」。
    """
    __tablename__ = "orders"

    # 訂單流水號 (主鍵)
    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    
    # 訂單唯一識別序號 (用於防重)
    order_sn: Mapped[str] = mapped_column(String(64), unique=True, index=True, nullable=False)
    
    # 關聯之商品 ID (外鍵)
    product_id: Mapped[int] = mapped_column(ForeignKey("products.id"), nullable=False)
    
    # 點單數量
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    
    # 購買當下的商品單價快照 (避免日後商品調價導致歷史訂單金額對不起來，防禦性商用設計)
    price: Mapped[Decimal] = mapped_column(Numeric(10, 2), nullable=False)
    
    # 購買當下的訂單總額快照 (單價 * 數量，採用 Numeric 類型避免浮點運算精確度流失)
    total_amount: Mapped[Decimal] = mapped_column(Numeric(10, 2), nullable=False)
    
    # 點單來源渠道 (儲存為字串，方便未來動態擴充，限制長度 20)
    channel: Mapped[OrderChannel] = mapped_column(
        String(20), 
        default=OrderChannel.POS, 
        nullable=False
    )
    
    # 訂單生命週期狀態 (限制長度 20)
    status: Mapped[OrderStatus] = mapped_column(
        String(20), 
        default=OrderStatus.PENDING, 
        nullable=False
    )
    
    # 建立時間 (時區感知 UTC)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), 
        server_default=func.now(), 
        nullable=False
    )
    
    # 更新時間 (時區感知 UTC)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), 
        server_default=func.now(), 
        onupdate=func.now(), 
        nullable=False
    )

    # 建立與 Product 表的關係映射，便於進行 ORM 跨表查詢
    product: Mapped["Product"] = relationship()
