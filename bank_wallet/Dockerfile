FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

COPY . ./bank_wallet/

EXPOSE 8001

CMD ["uvicorn", "bank_wallet.main:app", "--host", "0.0.0.0", "--port", "8001"]