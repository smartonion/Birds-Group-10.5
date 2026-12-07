ARG BASE_IMAGE=python:3.12-slim
FROM ${BASE_IMAGE}
WORKDIR /app
COPY requirements.txt ./
COPY radar_stream/requirements-lighting.txt radar_stream/requirements-lighting.txt
RUN python3 -m pip install --no-cache-dir -r requirements.txt -r radar_stream/requirements-lighting.txt
RUN apt-get update && apt-get install -y --no-install-recommends libexpat1 \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -c "import confluent_kafka, psycopg, numpy, h5py, shapely, pyproj, rasterio"
COPY radar_stream/ radar_stream/
COPY database/ database/
COPY deployment/ deployment/
COPY radar_processing/radar/ radar_processing/radar/
COPY radar_processing/experiments/hrrr.py radar_processing/experiments/hrrr.py
COPY radar_data/grid_cells.json radar_data/grid_boundaries.geojson radar_data/
ENV RADAR_ARTIFACT_ROOT=/var/lib/klsx
ENTRYPOINT ["python3", "-m", "radar_stream"]
CMD ["--help"]
