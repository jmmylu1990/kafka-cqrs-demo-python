from datetime import datetime, timezone
from sqlalchemy import Column, Integer, String, Numeric, DateTime
from app.db.base import Base

class OutboxEvent(Base):
    """
    本地 Outbox 暫存事件資料模型。
    
    當 Kafka 連線發生異常時，系統會自動降級將秒殺點單事件寫入此表。
    後續由背景重送發送器定期讀取此表重新投遞事件，實現分散式交易的最終一致性。
    """
    __tablename__ = "outbox_events"

    id = Column(Integer, primary_key=True, index=True)
    
    # 點單流水序號，具備唯一約束限制 (Idempotency Key)
    order_sn = Column(String(64), unique=True, index=True, nullable=False)
    
    # 秒殺商品 ID
    product_id = Column(Integer, nullable=False)
    
    # 購買數量
    quantity = Column(Integer, nullable=False)
    
    # 歷史結帳單價與總金額
    price = Column(Numeric(10, 2), nullable=False)
    total_amount = Column(Numeric(10, 2), nullable=False)
    
    # 購買管道 (e.g. WEB, POS, UBER_EATS)
    channel = Column(String(20), nullable=False)
    
    # 事件發送狀態: 
    # - "PENDING": 等待重送中
    # - "FAILED_DEAD": 重送超過上限失敗 (死信狀態，轉入 DLQ 等待排查)
    status = Column(String(20), default="PENDING", index=True, nullable=False)
    
    # 當前已重試發送的次數
    retry_count = Column(Integer, default=0, nullable=False)
    
    # 建立與更新時間
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc), nullable=False)
    updated_at = Column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
        nullable=False
    )
