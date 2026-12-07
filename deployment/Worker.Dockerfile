ARG APP_IMAGE=birds-app:1.2.0
ARG SCIENCE_IMAGE=birds-science:1.2.0-linux-amd64
FROM ${APP_IMAGE} AS application
FROM ${SCIENCE_IMAGE}
WORKDIR /app
COPY --from=application /app/requirements.txt ./
COPY --from=application /app/radar_stream/requirements-lighting.txt radar_stream/requirements-lighting.txt
# A relocatable CPython keeps the Kafka driver separate from the validated radar interpreter.
RUN /opt/radar-venv/bin/python -m pip install --no-cache-dir --target=/tmp/uv-tool uv==0.9.9 \
    && UV_NATIVE_TLS=true UV_PYTHON_INSTALL_DIR=/opt/app-python /tmp/uv-tool/bin/uv python install 3.12.12 \
    && UV_PYTHON_INSTALL_DIR=/opt/app-python /tmp/uv-tool/bin/uv venv /opt/app-venv --python 3.12.12 --managed-python \
    && /tmp/uv-tool/bin/uv pip install --no-cache --python /opt/app-venv/bin/python -r requirements.txt -r radar_stream/requirements-lighting.txt \
    && rm -rf /tmp/uv-tool
COPY --from=application /app /app
ENV RADAR_PYTHON=/opt/radar-venv/bin/python RADAR_PROCESSOR_DIR=/app/radar_processing \
    PATH="/opt/app-venv/bin:${PATH}"
RUN python -c "import confluent_kafka, psycopg, rasterio; from hashlib import file_digest" \
    && /opt/radar-venv/bin/python -c "from radar_stream.native import normalize"
ENTRYPOINT ["/opt/app-venv/bin/python","-m","radar_stream.live"]
CMD ["--worker"]
