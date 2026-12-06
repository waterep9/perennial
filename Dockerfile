FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PERENNIAL_DATA_DIR=/app/data \
    PERENNIAL_SWEEP_INTERVAL=0.5

WORKDIR /app

# 先装依赖再拷代码，利用镜像层缓存
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir . && \
    addgroup --system perennial && adduser --system --ingroup perennial perennial && \
    mkdir -p /app/data && chown -R perennial:perennial /app

COPY docker/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

USER perennial
EXPOSE 8080
VOLUME ["/app/data"]

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz',timeout=2).status==200 else 1)"

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["uvicorn", "perennial.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8080"]
