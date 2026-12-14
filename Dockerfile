FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

# Install lightweight serving & analytics dependencies for the BI Dashboard
COPY requirements-serving.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements-serving.txt

# Copy configuration, source code, Gold datasets, and trained model artifacts
COPY configs/ ./configs/
COPY src/ ./src/
COPY data/seeds/ ./data/seeds/
COPY data/silver/dq_report.json ./data/silver/dq_report.json
COPY data/gold/ ./data/gold/
COPY models/ ./models/

EXPOSE 8501

CMD ["python", "src/dashboard/app.py", "--host", "0.0.0.0", "--port", "8501", "--no-browser"]
