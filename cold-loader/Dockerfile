# syntax=docker/dockerfile:1

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY cold-loader/requirements.txt /app/requirements.txt
RUN pip install --upgrade pip && pip install -r /app/requirements.txt

COPY cold-loader/schema.py cold-loader/loader.py cold-loader/query_cold.py cold-loader/web_ui.py /app/

EXPOSE 8092
CMD ["python", "/app/loader.py"]
