# build context: services/
# Chạy root vì cần docker.sock (rủi ro đã ghi trong báo cáo); mã người dùng KHÔNG chạy ở đây mà trong container tạm.
FROM python:3.12-slim
WORKDIR /app
COPY sandbox-runner/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY sandbox-runner/app.py ./
EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
