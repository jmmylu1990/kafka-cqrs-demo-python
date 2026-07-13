from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    """
    用來載入與驗證應用程式所有設定的類別。
    
    使用 pydantic-settings 套件，它會自動：
    1. 從系統環境變數讀取。
    2. 如果系統環境變數不存在，則從 .env 檔案中讀取。
    3. 如果都找不到，且沒有預設值，則會拋出驗證錯誤。
    """
    
    # 應用程式基本設定 (有設定預設值)
    APP_NAME: str = "iCHEF Flash Sale Ordering System"
    ENV: str = "development"  # 例如: development, testing, production
    DEBUG: bool = True
    
    # 資料庫連線設定 (無預設值，強制要求在環境變數或 .env 中提供)
    DATABASE_URL: str
    TEST_DATABASE_URL: str
    
    # Redis 快取連線設定 (無預設值，用於原子庫存預扣)
    REDIS_URL: str
    
    # Kafka 訊息佇列設定 (無預設值，用於非同步接單)
    # Pydantic Settings 會自動將 JSON 格式的列表字串（如 '["localhost:9092"]') 解析為 list[str]
    KAFKA_BOOTSTRAP_SERVERS: list[str]
    KAFKA_TOPIC: str = "order_events"
    
    # 設定檔加載行為配置
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"  # 忽略無關的額外環境變數，防止出錯
    )

# 實例化全域設定物件，其他模組直接 import 此物件即可
settings = Settings()
