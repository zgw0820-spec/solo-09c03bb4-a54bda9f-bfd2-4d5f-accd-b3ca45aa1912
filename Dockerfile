FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    WAL_DATA_DIR=/data

WORKDIR /srv

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 8000

# 单进程即可：故障门控与状态都在进程内，多 worker 会破坏演练语义
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
