# Connect to Google Cloud Storage (unreleased)

!!! warning "Not in PyPI 0.2.0"
    This is in the repository only. It is verified only against synthetic loopback tests; no live Google Cloud project was used.

A bucket is read with the `gcs` extra and the application default credentials `google-auth` finds (for example after `gcloud auth application-default login`, or a service account named in `GOOGLE_APPLICATION_CREDENTIALS`). The requested scope is read-only. HMAC keys, key files as arguments and anonymous access are not supported.

```sh
uv sync --extra gcs --extra parquet
lake-discover find gs://my-bucket/warehouse/ --auth gcp-adc \
  --format parquet --inventory-out inventory.json
lake-discover inspect gs://my-bucket/warehouse/ inventory.json --auth gcp-adc \
  --path finance/actual.parquet --name actual --out actual.yaml
```

The token is bound to `https://storage.googleapis.com`; there is no endpoint option, and `GOOGLE_*` variables that would redirect it or replace the credential are refused. A 403 on a prefix is reported as `denied` and the scan is incomplete (exit code 3). `--auth gcp-adc` may start processes and contact networks outside the store.
