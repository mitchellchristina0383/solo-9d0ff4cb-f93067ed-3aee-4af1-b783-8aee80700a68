FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    SAMPLE_STATE_DIR=/tmp/sample-state

WORKDIR /srv

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY sample ./sample

# 8001: 场景/预留 API；20200-20299: 预留给调试客户端连接的样例端口段
EXPOSE 8001 20200-20299
CMD ["uvicorn", "sample_app:app", "--app-dir", "/srv/sample", "--host", "0.0.0.0", "--port", "8001"]
