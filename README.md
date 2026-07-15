# 跨平台餐飲非同步接單與庫存系統

這是一個基於 Python 現代非同步生態系（FastAPI + SQLAlchemy 2.0 Async + Redis + Kafka + PostgreSQL）所開發的高併發餐飲接單與秒殺庫存系統。

---

## 系統架構設計 (System Architecture)

本系統融合了**高併發快取預扣**、**訊息佇列削峰填谷**、**退路式降級 Outbox 本地暫存**與**背景庫存自動對帳補償**機制。整體架構交互關係如下圖：

```mermaid
graph TD
    User([使用者 / Locust 壓測客戶端]) -->|1. 建立訂單| API[FastAPI Web API]
    API -->|呼叫| Service[OrderService 業務服務層]
    
    subgraph 搶購快線 (正常通道)
        Service -->|2. Lua 腳本預扣| Redis[(Redis 快取庫存 :6380)]
        Service -->|3.1 發送接單事件| Kafka[Kafka 訊息佇列 :9094]
        Kafka -->|4. 訂閱事件| Worker[Order Consumer Worker]
        Worker -->|委託事件落庫| Service
        Service -->|5.1 原子扣減實體庫存| PostgreSQL[(PostgreSQL 實體資料庫 :5432)]
        Service -->|5.2 寫入 PENDING 訂單| PostgreSQL
    end
    
    subgraph 容錯降級 (Kafka 斷線通道)
        Service -.->|3.2 拋出異常降級| OutboxDB[PostgreSQL outbox_events 暫存表]
        Publisher[Outbox Publisher Worker] -->|定期重發| Service
        Service -->|嘗試重送| Kafka
        Service -.->|失敗達 5 次轉入死信| DLQ[FAILED_DEAD 狀態]
    end

    subgraph 庫存防護與對帳
        Reconciler[Reconciliation Worker] -->|定期對帳| Service
        Service -->|比對實體庫存| PostgreSQL
        Service -->|同步修正偏差| Redis
    end

    subgraph 指標監控與可視化
        API -->|Expose /metrics| Prometheus[(Prometheus :9090)]
        Prometheus -->|定期拉取指標| Grafana[(Grafana 儀表板 :3000)]
        Service -.->|更新自訂指標| Prometheus
    end
```

---

## 分散式交易與高可用容錯架構權衡

在高併發秒殺系統中，針對「訊息不遺失（Guaranteed Delivery）」與「極致吞吐量（Throughput）」之間的衝突，本專案特別對以下兩種設計模式進行了權衡，並選擇了 **方案 A：退路式降級 Outbox** 做為架構支柱：

### 方案 A：退路式降級 Outbox (Fallback Outbox - 本專案採用)
* **平日通道 (Kafka 正常)**：`API -> Redis 預扣庫存 -> Kafka -> 立即回傳 202` (無任何資料庫 I/O)。
* **容錯通道 (Kafka 斷線)**：`API -> Redis 預扣庫存 -> Kafka 失敗 -> 寫入 PostgreSQL outbox_events 暫存表`。
* **架構特點**：
  * **平日效能極高**：避開了資料庫磁碟寫入與事務鎖，能輕鬆承載每秒數萬次的高併發搶購。
  * **故障隔離良好**：Kafka 當機時活動依然能繼續進行，因為只有搶到庫存的少數成功請求（例如 1000 個）會退一步寫入資料庫暫存表，資料庫安全無虞。
  * **微小風險**：在極罕見的瞬間（例如 Redis 扣減成功、但尚未寫入 Kafka 或 Outbox 前，伺服器突然遭遇不可抗力之斷電），可能丟失該筆接單事件。

### 方案 B：嚴格交易型 Outbox (Strict Transactional Outbox)
* **執行流程**：不論 Kafka 是否健全，每次 API 收到請求皆強制開啟資料庫交易，將訂單與 Outbox 事件**同步寫入 PostgreSQL**，隨後由背景任務不斷撈出重送至 Kafka。
* **架構特點**：
  * **可靠度 100% (無遺失風險)**：利用資料庫的強一致性事務機制，保證「接單成功」與「事件記錄」絕對同生共死，即使斷電也絕不漏單。
  * **效能瓶頸**：資料庫平時就必須承受每一次成功下單 of I/O 寫入，在高併發秒殺時，資料庫連線與事務鎖會被瞬間擠爆，容易成為系統瓶頸而癱瘓。

---

## 一鍵部署與啟動指南 (Docker Compose)

本專案已實現**全容器化部署**，一鍵指令即可自動啟動所有關聯基礎設施（Zookeeper、Kafka、Redis、PostgreSQL）與應用伺服器（FastAPI + 3 大背景 Worker + Prometheus + Grafana）：

### 1. 啟動完整服務環境
```bash
docker compose up -d --build
```
*這將會自動編譯專案 Dockerfile，並在 App 容器啟動時自動套用 Alembic 資料庫遷移建表（`alembic upgrade head`）。*

### 2. 追蹤應用程式日誌
```bash
docker logs -f flash_sale_app
```

### 3. 停止與清理容器 (含 Volumes 磁碟清理)
```bash
docker compose down -v
```

---

## 核心 RESTful API 運作與測試指南

以下為核心業務 API 的呼叫說明，可用於本機或透過 `curl` 進行測試：

### 1. 初始化商品快取庫存
在秒殺開始前，將商品資料庫實體庫存同步加載至 Redis 快取中。
* **請求路徑**：`POST http://localhost:8000/orders/initialize-stock/{product_id}?stock={count}`
* **範例** (初始化商品 ID 1，庫存 1000 份)：
```bash
curl -X POST "http://localhost:8000/orders/initialize-stock/1?stock=1000"
```

### 2. 搶購下單 API (削峰填谷/非同步受理)
使用者呼叫下單，成功預扣 Redis 快取後將立即返回 202 受理狀態，並在背景排隊寫入資料庫。
* **請求路徑**：`POST http://localhost:8000/orders/`
* **範例**：
```bash
curl -X POST "http://localhost:8000/orders/" \
     -H "Content-Type: application/json" \
     -d '{"product_id": 1, "quantity": 1, "channel": "WEB"}'
```
* **預期響應**：
```json
{
  "order_sn": "ORD-20260715120000-XXXXXXXX",
  "status": "PENDING",
  "price": 100.00,
  "total_amount": 100.00,
  "message": "點單已受理，正在排隊處理中"
}
```

### 3. 查詢訂單狀態
* **請求路徑**：`GET http://localhost:8000/orders/{order_sn}`
* **範例**：
```bash
curl -X GET "http://localhost:8000/orders/ORD-20260715120000-XXXXXXXX"
```

### 4. 模擬金流支付 (更新狀態 / 付款取消回退)
若付款失敗或使用者主動取消，系統會自動在資料庫與 Redis 中回退對應的預扣庫存，防止少賣。
* **請求路徑**：`POST http://localhost:8000/orders/{order_sn}/pay?payment_success={true|false}`
* **範例** (模擬付款失敗，退回庫存)：
```bash
curl -X POST "http://localhost:8000/orders/ORD-20260715120000-XXXXXXXX/pay?payment_success=false"
```

### 5. Prometheus 指標檢視
* **請求路徑**：`GET http://localhost:8000/metrics`
```bash
curl -X GET "http://localhost:8000/metrics"
```

---

## Locust 壓測實戰手冊

專案提供了開箱即用的壓力測試腳本，能在 15 秒內模擬數百高併發秒殺搶購：

### 1. 預載壓測數據 (Seed)
執行本機腳本，自動建立壓測商品、清除歷史訂單並預載 Redis 快取 1000 庫存：
```bash
uv run tests/seed_perf.py
```

### 2. 執行無介面 (Headless) 壓測
以 100 併發、每秒新增 20 個用戶的速度，進行為期 15 秒的極限搶購：
```bash
uv run locust -f tests/locustfile.py --headless -u 100 -r 20 --run-time 15s --html report.html
```

### 3. 執行資料一致性校對
壓測結束後，執行校對腳本，檢查 `Redis 庫存扣減數 == PostgreSQL 實體扣減數 == 成功下單數`：
```bash
uv run tests/verify_perf.py
```
*若對帳無誤，會輸出 `[SUCCESS] 數據強一致性校驗通過！`*

---

## Prometheus 與 Grafana 監控觀測

系統運行時，Prometheus 會每 2 秒向 API 伺服器抓取性能數據，並由 Grafana 呈現直觀的監控圖表。

### 1. 登入監控服務
* **Prometheus 主頁**：`http://localhost:9090` (可查詢所有自訂 metrics)
* **Grafana 儀表板**：`http://localhost:3000`
  - **登入密碼**：`admin` / `admin`
  - **預載儀表板**：在搜尋欄或目錄中點選 **Flash Sale System Monitor Dashboard**

### 2. 監控指標說明
在 Grafana 中可觀測到以下關鍵秒殺指標：
* **System QPS (Throughput)**: 監控點單 API 請求的每秒處理次數。
* **FastAPI HTTP Response Time (Average)**: 監控高併發時的平均響應耗時（秒）。
* **Redis Cache Stock Level** (`flash_sale_redis_stock`): 實時呈現商品快取庫存逐步降為 0 的折線圖。
* **Outbox Table Event Accumulation** (`flash_sale_outbox_pending_events`): 監視 Outbox 積壓量。正常情況下為 0。若 Kafka 發生故障，此數值會上升，故障排除後 Publisher 重送完畢將自動回歸至 0。
* **Order Status History** (`flash_sale_orders_count_total`): 分類呈現排隊中 (`PENDING`)、付款成功 (`PAID`) 與付款取消 (`CANCELLED`) 的實體訂單累計趨勢。
