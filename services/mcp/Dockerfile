# build context: services/  (một image cho cả 3 MCP server; compose chọn file chạy)
FROM python:3.12-slim
WORKDIR /app
COPY mcp/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY shared/auth.py mcp/*.py ./
USER 65534
EXPOSE 8000
CMD ["python", "data.py"]
