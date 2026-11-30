FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    TZ=Europe/Ljubljana

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY livemap.py depts_all.csv earesponder.html ./

EXPOSE 8080

CMD ["sh", "-c", "python -u livemap.py --host 0.0.0.0 --port ${PORT:-8080} --list depts_all.csv"]
