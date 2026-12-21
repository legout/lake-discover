# Connect to Google Cloud Storage

!!! note "Testing scope"
    Verified only against synthetic loopback tests; no live Google Cloud project was used.

A bucket is read with the `gcs` extra and the application default credentials `google-auth` finds (for example after `gcloud auth application-default login`, or a service account named in `GOOGLE_APPLICATION_CREDENTIALS`). The requested scope is read-only. HMAC keys, key files as arguments and anonymous access are not supported.

```sh
uv tool install "lake-discover[gcs,parquet]==0.3.1"
lake-discover find gs://my-bucket/warehouse/ --auth gcp-adc \
  --format parquet --inventory-out inventory.json
lake-discover inspect gs://my-bucket/warehouse/ inventory.json --auth gcp-adc \
  --path finance/actual.parquet --name actual --out actual.yaml
```

The token is bound to `https://storage.googleapis.com`; there is no endpoint option, and `GOOGLE_*` variables that would redirect it or replace the credential are refused. A 403 on a prefix is reported as `denied` and the scan is incomplete (exit code 3). `--auth gcp-adc` may start processes and contact networks outside the store.
