# Dockerfile
FROM python:3.11-slim

# Nice defaults
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Optional system tools (handy for healthchecks & debugging)
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install Python deps first (better layer caching)
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip setuptools wheel && \
    pip install --no-cache-dir -r requirements.txt

# Bring in your code
COPY . .

# Default command is overridden per-service in docker-compose.yml
CMD ["python", "-c", "print('Specify a service command in docker-compose.yml')"]
