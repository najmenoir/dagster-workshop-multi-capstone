FROM python:3.11-slim

WORKDIR /opt/dagster/app

COPY requirements.txt .

RUN python -m pip install --upgrade pip && \
    python -m pip install \
    --no-cache-dir \
    --index-url https://pypi.org/simple \
    --timeout 120 \
    -r requirements.txt

COPY . .

EXPOSE 4003

CMD ["dagster", "api", "grpc", "-h", "0.0.0.0", "-p", "4003", "-f", "main.py"]