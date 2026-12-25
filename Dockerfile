FROM python:3.12-slim
WORKDIR /app
COPY app.py mcp_server.py index.html i18n.js ./
COPY lang/ ./lang/
ENV RUNNER_PORT=8080 RUNNER_STATUS_DB=/data/status.db RUNNER_IDLE_EXIT=0
VOLUME ["/data"]
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s \
  CMD python3 -c "import urllib.request;urllib.request.urlopen('http://127.0.0.1:8080/healthz')"
CMD ["python3", "app.py"]
