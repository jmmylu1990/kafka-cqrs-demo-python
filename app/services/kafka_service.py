import json
import logging
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError

logger = logging.getLogger(__name__)

class KafkaService:
    """
    AIOKafka 生產者服務，負責將訂單事件非同步發送到 Kafka 佇列中，
    以達到接單端削峰填谷（Peak Shaving）與極速響應的目的。
    """
    def __init__(self):
        self.producer: AIOKafkaProducer | None = None
        self.topic: str | None = None

    async def initialize(self, bootstrap_servers: list[str], topic: str):
        """
        初始化並啟動 AIOKafkaProducer。
        """
        logger.info(f"正在初始化 AIOKafkaProducer，目標 Brokers: {bootstrap_servers}，Topic: {topic}")
        self.topic = topic
        
        # 建立生產者執行個體
        # value_serializer 會自動將傳入的 dict 轉換成 JSON 字串並以 utf-8 編碼為 bytes 發送
        self.producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        
        try:
            await self.producer.start()
            logger.info("AIOKafkaProducer 啟動成功，就緒發送事件")
        except KafkaConnectionError as e:
            logger.error(f"無法連線至 Kafka Broker: {e}")
            raise e

    async def close(self):
        """
        優雅關閉生產者連線，釋放 Socket 資源。
        """
        if self.producer:
            logger.info("正在停止 AIOKafkaProducer...")
            await self.producer.stop()
            logger.info("AIOKafkaProducer 停止完成")

    async def send_order_event(
        self, 
        order_sn: str, 
        product_id: int, 
        quantity: int, 
        channel: str, 
        price: str | float, 
        total_amount: str | float
    ):
        """
        發送點單事件到 Kafka 主題。
        
        在高可靠要求的交易系統中，使用 send_and_wait() 確保事件成功寫入 
        Kafka Broker 並取得 Ack，防止訊息在中途遺失。
        同時將金額轉為字串形式發送，防止 JSON 傳輸過程中的浮點數精度丟失。
        """
        if not self.producer or not self.topic:
            raise RuntimeError("KafkaService 尚未初始化，請先呼叫 initialize()")
            
        event = {
            "order_sn": order_sn,
            "product_id": product_id,
            "quantity": quantity,
            "channel": channel,
            "price": str(price),                  # 轉字串，規避 JSON Decimal 序列化失敗與浮點數精度問題
            "total_amount": str(total_amount)     # 轉字串，規避 JSON Decimal 序列化失敗與浮點數精度問題
        }
        
        logger.info(f"正在發送訂單事件到 Kafka [Topic: {self.topic}]: {event}")
        # 發送事件並同步等待 Broker 的收訖確認 (Acknowledge)
        await self.producer.send_and_wait(self.topic, event)
        logger.info(f"訂單事件發送成功 [order_sn: {order_sn}]")

# 全域單例服務物件
kafka_service = KafkaService()
