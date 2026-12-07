ARG BASE_IMAGE=python:3.12-slim
FROM ${BASE_IMAGE}
WORKDIR /app
COPY requirements.txt ./
RUN python3 -m pip install --no-cache-dir -r requirements.txt
COPY radar_stream/ radar_stream/
COPY database/radar_store.py database/radar_store.py
COPY radar_processing/radar/ radar_processing/radar/
COPY radar_processing/experiments/hrrr.py radar_processing/experiments/hrrr.py
COPY radar_data/grid_cells.json radar_data/grid_boundaries.geojson radar_data/
ENV RADAR_ARTIFACT_ROOT=/var/lib/klsx
ENTRYPOINT ["python3", "-m", "radar_stream"]
CMD ["--help"]
