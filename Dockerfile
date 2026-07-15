# ==========================================
# Build 階段：利用 uv 安裝專案依賴與虛擬環境
# ==========================================
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim AS builder

WORKDIR /app

# 關閉 uv 的遙測與全域快取，確保 Docker 建置無污染
ENV UV_COMPILE_BYTECODE=1
ENV UV_LINK_MODE=copy

# 1. 複製專案設定檔
COPY pyproject.toml ./

# 2. 安裝依賴 (排除本機開發用的 tests/locust，只安裝生產運行必要套件)
RUN uv sync --no-dev --no-cache --no-install-project

# 3. 複製應用程式原始碼與資料庫遷移腳本
COPY app ./app
COPY alembic.ini ./alembic.ini
COPY alembic ./alembic

# 4. 同步專案以寫入專案本身
RUN uv sync --no-dev --no-cache

# ==========================================
# Runtime 階段：極簡運行環境，不含編譯工具
# ==========================================
FROM python:3.12-slim-bookworm AS runner

WORKDIR /app

# 設定環境變數：確保 Python print 能即時輸出 Log 至 Docker 終端機
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

# 將虛擬環境的路徑加入 PATH，即可直接調用其中的指令 (如 uvicorn)
ENV PATH="/app/.venv/bin:$PATH"

# 1. 從 builder 階段複製已經同步好的虛擬環境
COPY --from=builder /app/.venv /app/.venv

# 2. 從 builder 階段複製專案程式碼與資料庫遷移腳本
COPY --from=builder /app/app /app/app
COPY --from=builder /app/alembic.ini /app/alembic.ini
COPY --from=builder /app/alembic /app/alembic

# 曝露 FastAPI Web API 預設監聽的連接埠
EXPOSE 8000

# 預設啟動命令：運行 Uvicorn 伺服器
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
