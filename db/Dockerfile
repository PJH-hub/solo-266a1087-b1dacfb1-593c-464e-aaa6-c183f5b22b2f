FROM python:3.12-slim
WORKDIR /app
COPY db_server.py /app/
ENV DB_PORT=5001 DB_PATH=/data/storage.db
EXPOSE 5001
# 仅标准库，无 pip 依赖，可离线构建与启动
CMD ["python3", "/app/db_server.py"]
