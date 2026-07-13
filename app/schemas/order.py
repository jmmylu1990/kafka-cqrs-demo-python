from decimal import Decimal
from pydantic import BaseModel, Field
from app.models.order import OrderChannel, OrderStatus

class OrderCreate(BaseModel):
    """
    建立訂單的 API 輸入驗證格式 (Request Body)。
    """
    product_id: int = Field(..., description="要購買的商品 ID", gt=0)
    quantity: int = Field(..., description="購買數量，必須大於 0", gt=0)
    channel: OrderChannel = Field(OrderChannel.POS, description="點單來源管道 (POS, WEB, UBER_EATS, FOODPANDA)")

class OrderResponse(BaseModel):
    """
    點單受理成功後的回傳格式 (Response Body)。
    由於採用「非同步接單」模式，此時訂單在資料庫中尚未建立完成，
    故回傳狀態為 PENDING，並附上唯一訂單序號以供追蹤。
    """
    order_sn: str = Field(..., description="由系統生成的唯一點單流水號")
    status: OrderStatus = Field(..., description="當前的訂單狀態 (初始化預設為 PENDING)")
    price: Decimal = Field(..., description="交易當下的商品單價快照 (Decimal 型態)")
    total_amount: Decimal = Field(..., description="交易當下的總結帳金額快照 (Decimal 型態)")
    message: str = Field(..., description="業務處理狀態說明")

    model_config = {
        "from_attributes": True  # 支援 SQLAlchemy 2.0 ORM 物件的欄位屬性自動轉換
    }
