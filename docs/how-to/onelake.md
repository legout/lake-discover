# Connect to Microsoft Fabric OneLake (unreleased)

!!! warning "Not in PyPI 0.2.0"
    This is in the repository only. It is verified only against synthetic loopback tests; no live OneLake or Fabric tenant was used.

OneLake's Files area is read with the `azure` extra and the identity `DefaultAzureCredential` finds. Use the workspace and item **GUIDs** from the Fabric item's URL, not their names. Any hexadecimal case works; documents record both ids in lowercase. `Files` and the prefix are case-sensitive.

```sh
uv sync --extra azure --extra parquet
lake-discover find onelake://WORKSPACE-GUID/ITEM-GUID/Files/warehouse/ --auth azure-default \
  --format parquet --inventory-out inventory.json
lake-discover inspect onelake://WORKSPACE-GUID/ITEM-GUID/Files/warehouse/ inventory.json --auth azure-default \
  --path finance/actual.parquet --name actual --out actual.yaml
```

The token is bound to `https://onelake.blob.fabric.microsoft.com`; there is no endpoint option. Only the `Files` area is supported (no `Tables`, shortcuts or DFS API). A 403 on a prefix is reported as `denied` and the scan is incomplete (exit code 3). `--auth azure-default` may start processes and contact networks outside the store.
