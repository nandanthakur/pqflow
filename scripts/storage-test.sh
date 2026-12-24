#!/usr/bin/env bash
# Start the object storage emulators from docker-compose.yml and run the S3, GCS
# and Azure integration tests against them. The emulators keep running afterwards:
# `docker compose stop` stops them.
set -euo pipefail
cd "$(dirname "$0")/.."

bucket_jobs=(create-bucket create-gcs-bucket create-azure-container)
docker compose up -d "${bucket_jobs[@]}"

# `up -d` returns before the jobs have made the buckets, so the first tests could
# find none.
for job in "${bucket_jobs[@]}"; do
  status="$(docker wait "$(docker compose ps -aq "$job")")"
  if [[ "$status" != 0 ]]; then
    docker compose logs --tail 20 "$job" >&2
    echo "$job failed with exit code $status" >&2
    exit 1
  fi
done

failed=()
for storage in s3 gcs azure; do
  "scripts/$storage-test.sh" || failed+=("$storage")
done
if [[ ${#failed[@]} -gt 0 ]]; then
  echo "failed: ${failed[*]}" >&2
  exit 1
fi
