#!/bin/bash

# Create an alias for administrating MinIO (local)
mc alias set local http://minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD