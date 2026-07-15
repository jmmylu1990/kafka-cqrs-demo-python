import asyncio
import json
import logging
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaConnectionError

from app.config import settings
from app.services.order_service import order_service

logger = logging.getLogger(__name__)


class OrderConsumerWorker:
    """
    背景訂單處理 Worker，非同步訂閱 Kafka 的訂單事件。
    職責僅為維護 Kafka 連線生命週期與拉取事件，業務處理完全委託給 order_service。
    """
    def __init__(self):
        self.consumer: AIOKafkaConsumer | None = None
        self.task: asyncio.Task | None = None
        self.is_running = False

    async def start(self):
        """
        啟動 Kafka 消費者背景協程任務。
        """
        self.is_running = True
        self.consumer = AIOKafkaConsumer(
            settings.KAFKA_TOPIC,
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            group_id="order_worker_group",
            auto_offset_reset="earliest",
            value_deserializer=lambda m: json.loads(m.decode("utf-8"))
        )
        try:
            await self.consumer.start()
            logger.info("AIOKafkaConsumer 啟動成功，開始監聽訂單事件...")
        except KafkaConnectionError as e:
            logger.error(f"Kafka Consumer 連線失敗: {e}")
            raise e

        # 啟動非同步背景迴圈任務
        self.task = asyncio.create_task(self._consume_loop())

    async def stop(self):
        """
        優雅停止 Kafka 消費者，並取消背景處理任務。
        """
        self.is_running = False
        if self.consumer:
            logger.info("正在停止 AIOKafkaConsumer...")
            await self.consumer.stop()
            logger.info("AIOKafkaConsumer 停止完成")
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
            logger.info("背景 Consumer 任務已取消")

    async def _consume_loop(self):
        """
        消費訊息的無窮迴圈，負責持續拉取訊息。
        """
        try:
            async for msg in self.consumer:
                if not self.is_running:
                    break
                event = msg.value
                logger.info(f"收到訂單事件: {event}")
                try:
                    await order_service.process_order_event(event)
                except Exception as e:
                    logger.error(f"處理訂單事件失敗 [order_sn: {event.get('order_sn')}]: {e}", exc_info=True)
        except asyncio.CancelledError:
            logger.info("Consumer 迴圈收到取消信號，停止執行。")
        except Exception as e:
            logger.error(f"Consumer 迴圈發生未預期錯誤: {e}", exc_info=True)


    async def process_order_event(self, event: dict) -> None:
        """
        對外曝露的訂單事件處理介面，委託給 order_service 處理。
        """
        await order_service.process_order_event(event)


# 全域單例背景 Worker 物件
order_consumer_worker = OrderConsumerWorker()
