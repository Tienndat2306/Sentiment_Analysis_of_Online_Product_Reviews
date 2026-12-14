FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

# Install lightweight serving & analytics dependencies for the BI Dashboard
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir \
    numpy>=1.24.0 \
    pandas>=2.0.0 \
    pyarrow>=14.0.0 \
    deltalake>=0.20.0 \
    scikit-learn>=1.3.0 \
    joblib>=1.3.0 \
    scipy>=1.11.0 \
    fastapi>=0.100.0 \
    jinja2>=3.1.0 \
    requests>=2.31.0 \
    uvicorn>=0.23.0 \
    pydantic>=2.0.0 \
    PyYAML>=6.0.0 \
    python-dotenv>=1.0.0 \
    pymongo>=4.5.0

# Copy configuration, source code, Gold datasets, and trained model artifacts
COPY configs/ ./configs/
COPY src/ ./src/
COPY data/seeds/ ./data/seeds/
COPY data/silver/dq_report.json ./data/silver/dq_report.json
COPY data/gold/ ./data/gold/
COPY models/ ./models/

EXPOSE 8501

CMD ["python", "src/dashboard/app.py", "--host", "0.0.0.0", "--port", "8501", "--no-browser"]
