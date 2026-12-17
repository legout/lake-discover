# Connect to Azure Blob Storage (unreleased)

!!! warning "Not in PyPI 0.2.0"
    This is in the repository only. It was verified only against a synthetic loopback endpoint injected by the tests, not a live Azure account.

Azure Blob Storage and ADLS Gen2 (through its Blob access) are read with the `azure` extra and the signed-in identity `DefaultAzureCredential` finds. Storage-account keys, SAS tokens and anonymous access are not supported, and the tool never lists your accounts.

```sh
uv sync --extra azure --extra parquet
lake-discover find az://container/warehouse/ --account myaccount --auth azure-default \
  --format parquet --inventory-out inventory.json
lake-discover inspect az://container/warehouse/ inventory.json --account myaccount --auth azure-default \
  --path finance/actual.parquet --name actual --out actual.yaml
```

The token is bound to the account's own origin, `https://myaccount.blob.core.windows.net`: `--endpoint-url` and `--allow-http` are refused for `az://`, and so are Azure environment variables that would redirect it. The tests reach a loopback server only through an injected test seam. `--auth azure-default` may start processes (such as the Azure CLI) and contact networks outside the store. The root in documents is `az://myaccount/container/warehouse/`. Your identity needs read and list permission on the container (for example Storage Blob Data Reader); a 403 on a prefix is reported as `denied` and the scan is incomplete (exit code 3).
