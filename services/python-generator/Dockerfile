FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config.yaml .
COPY generator ./generator

ENTRYPOINT ["python", "-m", "generator.main"]
CMD ["--profile", "dev", "--validate"]
