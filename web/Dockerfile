FROM python:3.12-slim
WORKDIR /app
COPY app.py /app/
ENV PORT=8080
EXPOSE 8080
# 仅标准库，无 pip 依赖，可离线构建与启动
CMD ["python3", "/app/app.py"]
