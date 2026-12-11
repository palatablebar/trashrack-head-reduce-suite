FROM python:3.11-slim

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
COPY tests ./tests
COPY docs ./docs

ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1 \
    TRASHRACK_DB_PATH=/tmp/trashrack_ledger.db

EXPOSE 8000

CMD ["python3", "-m", "trashrack_head_reduce.cli", "serve", "--host", "0.0.0.0", "--port", "8000"]
