FROM python:3.11-slim

ARG DEBIAN_FRONTEND=noninteractive
# geopandas/rasterio wheels bundle GDAL libs; engine v2 also calls the `gdalbuildvrt` CLI -> gdal-bin.
RUN apt-get update && apt-get install -y --no-install-recommends gdal-bin \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir \
    numpy "pandas>=2.0" "geopandas>=1.0" "shapely>=2.0" pyproj pyarrow psutil \
    "PyYAML>=6.0" "sqlalchemy>=2.0" psycopg2-binary pytest rasterio requests pystac-client

WORKDIR /workspaces/rnr-pipeline
COPY pyproject.toml ./
COPY src/ ./src/
RUN pip install --no-cache-dir --no-deps -e .

# the code is bind-mounted at runtime (see docker-compose.yaml); PYTHONPATH makes live edits win
ENV PYTHONPATH=/workspaces/rnr-pipeline/src
ENTRYPOINT ["python", "-m", "rnr_pipeline.cli"]
CMD ["--help"]
