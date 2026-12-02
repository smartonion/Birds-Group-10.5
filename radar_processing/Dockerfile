FROM rocker/r-ver:4.4.1
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 python3-venv ca-certificates cmake make g++ gfortran pkg-config libgsl-dev libhdf5-dev \
    libgdal-dev libgeos-dev libproj-dev proj-data libudunits2-dev libnetcdf-dev \
    libcurl4-openssl-dev libssl-dev libxml2-dev libsqlite3-dev libbz2-dev liblzma-dev \
    libpng-dev libjpeg-dev libtiff-dev libfontconfig1-dev libfreetype6-dev \
    libharfbuzz-dev libfribidi-dev libglpk-dev libgit2-dev libxt-dev libicu-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/radar
COPY environment/python-linux.lock environment/python-linux.lock
RUN python3 -m venv /opt/radar-venv && /opt/radar-venv/bin/pip install --no-cache-dir -r environment/python-linux.lock
ENV PATH="/opt/radar-venv/bin:${PATH}" MISTNET_HOME=/opt/mistnet \
    OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
COPY environment/ environment/
RUN R_MAKEVARS_USER=/opt/radar/environment/Makevars CMAKE_BUILD_PARALLEL_LEVEL=2 \
    Rscript --vanilla environment/setup.R packages
RUN Rscript --vanilla environment/setup.R native
RUN Rscript --vanilla environment/setup.R model
COPY radar/ radar/
COPY experiments/hrrr.py experiments/hrrr.py
RUN python3 -m radar.processor --check
ENTRYPOINT ["python3","-m","radar.processor"]

