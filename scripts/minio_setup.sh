#!/bin/bash

# Create an alias for administrating MinIO (local)
mc alias set local http://minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD

# Create the buckets
mc mb local/raw
mc mb local/staging
mc mb local/curated
mc mb local/archive

# Create users
mc admin user add local $MINIO_DATAING_USER $MINIO_DATAING_PASSWORD
mc admin user add local $MINIO_DATAANA_USER $MINIO_DATAANA_PASSWORD

# Create policies
mc admin policy create local anonymous-read-only-policy policies/AnonymousReadOnly.json
mc admin policy create local data-analyst-policy policies/DataAnalystReadOnly.json
mc admin policy create local data-engineer-policy policies/DataEngineerReadWrite.json

# Attach policies to users
mc admin policy attach local anonymous-read-only-policy
mc admin policy attach local data-analyst-policy --user data-analyst
mc admin policy attach local data-engineer-policy --user data-engineer

# Manage object lifecycles in the buckets
mc ilm rule import local/raw < lifecycles/ilm_rule_raw.json
mc ilm rule import local/staging < lifecycles/ilm_rule_staging.json
mc ilm rule import local/curated < lifecycles/ilm_rule_curated.json
mc ilm rule import local/archive < lifecycles/ilm_rule_archive.json
