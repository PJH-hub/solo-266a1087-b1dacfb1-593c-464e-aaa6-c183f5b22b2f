FROM python:3.12-slim
WORKDIR /app
COPY stress.py /app/
# 仅标准库，无 pip 依赖，可离线构建与启动
CMD ["python3", "/app/stress.py"]
