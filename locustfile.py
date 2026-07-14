import os
import random
from locust import HttpUser, task, between

class FlashSaleUser(HttpUser):
    """
    Locust 壓力測試使用者行為模擬。
    專為秒殺高併發設計，模擬用戶以極高頻率（每 100ms ~ 500ms）瘋狂點單抢購。
    """
    # 使用者請求之間的時間間隔 (秒)
    wait_time = between(0.1, 0.5)

    def on_start(self):
        """
        初始化：從環境變數讀取目標商品 ID (預設為 1)。
        """
        self.product_id = int(os.getenv("LOCUST_PRODUCT_ID", 1))

    @task(5)
    def create_order(self):
        """
        模擬搶購下單 API 請求 (POST /orders/)。
        """
        payload = {
            "product_id": self.product_id,
            "quantity": random.randint(1, 2),  # 隨機搶購 1~2 件
            "channel": random.choice(["WEB", "POS", "UBER_EATS"])
        }
        
        headers = {
            "Content-Type": "application/json"
        }
        
        # 使用 catch_response=True 讓我們能夠手動判斷請求是成功或失敗
        with self.client.post("/orders/", json=payload, headers=headers, catch_response=True) as response:
            if response.status_code == 202:
                # 202 Accepted：表示非同步受理接單成功，為符合預期的成功搶購
                response.success()
            elif response.status_code == 400:
                # 400 Bad Request：若是因為庫存不足 (秒殺售罄)，在業務上為預期結果，不應記錄為系統故障
                data = response.json()
                if "已被搶購一空" in data.get("detail", ""):
                    response.success()
                else:
                    response.failure(f"預期外的 400 錯誤: {data.get('detail')}")
            elif response.status_code == 404:
                # 404 Not Found：若商品未初始化或不存在，標記為失敗
                response.failure("商品不存在 (未初始化)")
            else:
                # 其他所有狀態碼 (如 500) 均視為系統崩潰
                response.failure(f"HTTP {response.status_code} 錯誤: {response.text}")
