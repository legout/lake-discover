# 0003 · Dateigruppen und Tabellenstände

Revision 1 · Zur Planung freigegeben am 16.12.2026 („Beide freigeben“, vollständiger Entwurf 63e98672). [Plan](../plans/2026-12-16-0003-dataset-formats.md). Owner-Auswahl 16.12.2026: aktuelle Tabellenstände, aktive Dateien und Schema. Baut auf [0001](2026-12-16-0001-parquet-to-ossie.md) und [0002](2026-12-16-0002-access-find.md) auf. Keine Schreiboperationen, Zeilen, Zeitreisen, Katalogpflege oder automatische Vereinigung.

## Parquet

**G1** Eine reine Gruppe mit mindestens zwei direkten Parquet-Dateien zusätzlich als `file-group` über find --format parquet anbieten. Einzeldateien bleiben erhalten. Nur `inspect … --path finance/ --name finance --as parquet-group` wählt ausdrücklich alle direkten Parquet-Dateien; keine Rekursion, kein Glob. Ohne Opt-in bleiben actual und budget getrennt. Fremddateien blockieren die Gruppe. I1–I4 einschließlich aller Footer gelten.

**G2** Nur die exakten Sidecars `_metadata`, `_common_metadata`, `_file_metadata` an einer Dataset-Wurzel als Hinweise separat vermerken. Keine PyDala2-Zugehörigkeit behaupten. Bei sonst einheitlichen Hive-Ordnern trotz Sidecars Hive-Hinweis erzeugen. Nur mit `--as pydala` für Hive oder flache Parquet-Gruppen diese Sidecars aus der aktuellen Dateimenge ausnehmen. Nie Python-Objekte deserialisieren, Sidecars öffnen, erzeugen oder aktualisieren. Kein Snapshot- oder Katalogimport. Maßgeblich sind frische Listings und alle Footer. Fremde Sidecars oder Tabellenmarker sperren. Beispiel: zwei year=… plus _metadata und _file_metadata → zwei geprüfte Dateien, kein Sidecar-GET; zusätzlicher notes.txt → keine Bindung.

## Tabellen

**T1** Scan bleibt LIST-only. Marker sind keine Bestätigung. Neue Auswahl: `--as delta|iceberg|ducklake`; Python `await inspect(root, inventory, path="orders/", name="orders", as_format="delta")`. Alle neuen --as-Werte entsprechen as_format. Delta und Iceberg nur an passendem Kandidaten, nie bei Konflikt. Neue Prüfung ab expliziter Wurzel. Nur formatnotwendige Metadaten unter der erlaubten Wurzel lesen, keine Datenzeilen. Externe Pfade, fremde Hosts und nicht unterstützte Protokollmerkmale blockieren. Aufrufe, Deadline und Parallelität wie P3; zusätzlich `--max-metadata-bytes` (Python max_metadata_bytes, 64 MiB je Prüfung, kumulativ vor Anforderung). Limit oder fehlende Berechtigung → incomplete, keine Teilbindung. Kein automatischer Rohdatei-Fallback.

**T2 · Delta.** Letzten rekonstruierbaren aktuellen Logstand einschließlich vollständiger Checkpoints und nachfolgender lückenloser Commits auflösen. Schema aus Tabellenmetadaten, aktive Dateien über Add/Remove. Keine ältere Version bei Lücke. Nicht unterstützte Reader-Features einschließlich nicht beherrschter Deletion Vectors → blocked. Test: Version 0 fügt A hinzu, 1 entfernt A und fügt B hinzu, C liegt unreferenziert daneben → nur B, Version 1. Fehlender Zwischencommit verhindert Erfolg.

**T3 · Iceberg.** Aktuellen Metadatenzeiger nur von autoritativer Quelle übernehmen. Erste Ausbaustufe: explizit vom Aufrufer bestätigte aktuelle `--metadata-path` relativ zur Tabellenwurzel, nicht größter Dateiname; Ergebnis als vom Aufrufer vorgegebener Stand ausweisen. Ohne bestätigten Zeiger keine Freigabe. Aktuelles Schema, current-snapshot-id, Manifestliste und lebende Einträge auswerten. Gelöschte Dateien ausschließen; nicht unterstützte Delete-Semantik blockieren. Test: ältere und lexikalisch größere verwaiste Metadaten neben dem bestätigten Stand ändern das Ergebnis nicht. Keine automatische Suche nach verschobenen absoluten Pfaden.

**T4 · DuckLake.** Kein Schluss aus Parquet-Namen. Expliziter lokaler, schreibgeschützt geöffneter DuckDB-Katalog als erste Variante. Separater Einstieg:

```sh
lake-discover find /lake --format ducklake --catalog /catalog/lake.duckdb --name orders
lake-discover inspect /lake --as ducklake --catalog /catalog/lake.duckdb --schema main --table orders --name orders
```

Hier ersetzt die explizite Katalogauswahl das Inventar; Python inventory=None, catalog, schema, table analog, metadata_path für T3. find liest nur Katalogmetadaten statt Store-Scan, matches enthalten schema und table, kein inventory-out. Schema, Tabellenidentität und aktive Dateien in einer konsistenten Katalogsicht bestimmen. Kein automatisch geladenes SQL, keine Extension-Installation, keine externen Katalogverbindungen. Kataloggröße gegen Metadatenlimit prüfen. Außerhalb des Daten-Roots liegende Dateien, Inline-Daten und nicht unterstützte Deletes sperren. Test: zwei gleichnamige Tabellen in verschiedenen Schemas und eine abgelaufene Datei → nur die aktuelle Menge der gewählten Tabelle. Katalog und Sidecars bleiben unverändert.

## Ergebnis

**T5** Für neue Auswahlarten eigener Befund `type: inspection, version: 2` mit I4-Grundfeldern, kind entsprechend --as, budget zusätzlich max_metadata_bytes, used zusätzlich metadata_bytes. `binding` enthält format, relative Dataset-Wurzel path, sowie bei Tabellen die stabile Identität und den Stand (Delta table_id/version, Iceberg table_uuid/metadata_path/snapshot_id, DuckLake schema/table/table_id/snapshot_id). Dateien sortiert relativ zum freigegebenen Root, keine Credentials oder SQL. Nur bei verified vollständige Bindung, sonst binding=null und leere Listen. Änderung des beobachteten Zeigers während der Prüfung → incomplete. Widerspruch, leere Menge, nicht abbildbares Schema → blocked. Alte v1-Befunde bleiben lesbar.

**T6** Offline-Export nach O1 nur mit vollständiger, typgerechter Bindung. Tabellen immer über formatbewussten Verbraucher an den festgehaltenen Stand binden, niemals als Liste loser Parquet-Dateien interpretieren. Ossie enthält nur den logischen Namen. Abnahme je Format: unabhängiger Leser liefert auf synthetischer Fixture den erwarteten aktuellen Wert statt Summe aus alten und neuen Dateien. Ohne diesen Nachweis Format nicht für Export freigeben. Keine Live-Zugriffe ohne separate Genehmigung.
