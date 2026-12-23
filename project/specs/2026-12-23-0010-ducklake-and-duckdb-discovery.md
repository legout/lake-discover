# 0010 · DuckLake und DuckDB-Dateien erkennen und prüfen, auch im Objektspeicher

Status: **Entwurf, Revision 2 (nach unabhängigem Review), angenommen am 23.12.2026** („ok. fix first und M24 umsetzen“). Entschieden am 23.12.2026: DuckLake wird am Dateinamen erkannt; `.duckdb`-Dateien werden erkannt und ihre Tabellen geprüft.

## Anlass

`scan` hat keine Regel für DuckLake. Ein Tabellenordner mit `ducklake-<uuid>.parquet` erscheint nach dem Code als Parquet-Gruppe; wer sie exportiert, nimmt gelöschte oder ersetzte Dateien mit. `.duckdb`-Dateien sind Dateien unbekannten Formats. DuckLake wird heute nur mit lokalem Katalog und lokaler Wurzel geprüft.

## D1 · DuckLake am Dateinamen erkennen

- Treffer ist ein direkt gelisteter Dateiname, der vollständig `ducklake-<uuid>.parquet` oder `ducklake-<uuid>-delete.parquet` entspricht (UUID wie in 0005 G2). Ähnliche Namen zählen nicht; gleich benannte Fremddateien werden vorsorglich gesperrt.
- Der Ordner ist `ducklake-marker`, Status `uncertain`, eine Tabellengrenze ohne Nachfahren. Trifft auf derselben Ebene ein Delta- oder Iceberg-Hinweis zu: `conflict`, `blocked`. Die Haltepunkte von 0001 S1 bei Hive und numerischen Ebenen bleiben: Der Scan steigt nicht tiefer.
- Deshalb sperrt `inspect` selbst: Bei Parquet, Parquet-Gruppe, Hive und PyDala werden alle frischen Vorfahren, der ganze Auswahlordner und jedes Blatt geprüft, **vor** `--files`, `--sample` und dem ersten Fußzeilenzugriff. Auch ein ausgeschlossener Treffer und eine Einzeldatei neben einem Treffer sperren: Exit 3, keine Range-Anfrage, Hinweis auf den Katalog. Das gilt auch mit Altinventaren.
- Bei neuem Inventar sind Marker und darunter liegende Pfade keine Rohdateiauswahl (Exit 2 vor jedem Zugriff).
- Der Export lehnt alte Rohbefunde ab, deren Dateiliste einen Treffer enthält; Katalogbefunde (`ducklake`) sind ausgenommen.
- Grenze: Von Hand registrierte Dateien anderen Namens und Tabellen nur mit eingebetteten Daten werden nicht erkannt.

## D2 · DuckDB-Dateien erkennen

- `scan` meldet `*.duckdb` als Art `duckdb` und `*.ducklake` als Art `ducklake-catalog`, beide `candidate`, allein am Namen.
- Inventar Version 1 wird um diese Dateiarten und `ducklake-marker` (Präfix) erweitert. Alte `file`/`unknown`-Einträge und alte Gruppen bleiben lesbar. Strikte ältere Leser lehnen ein neues Inventar ganz ab; die Dokumentation sagt das.
- `.db` wird nicht am Namen erkannt, nur ausdrücklich angegeben. `DUCK` an den Bytes 8–12 ist ein Hinweis, kein Nachweis.

## D3 · Tabellen einer DuckDB-Datei

- `find ROOT --format duckdb --database PFAD [--name GLOB]` und `inspect ROOT --as duckdb --database PFAD --schema S --table T --name N` (ohne Inventar; `--name` bleibt Pflicht). `PFAD` bezeichnet genau eine Datei unter der Wurzel.
- Befund Version 2 mit `files: [PFAD]` und einer Bindung aus Dateipfad, Schema, Tabelle und beobachteter Dateiversion bzw. Prüfsumme der Kopie. Der Export prüft Typabbildung und Bindung offline streng.
- `blocked`: Sichten; Tabellen mit DuckLake-Metadaten sowie deren eingebettete Daten (Verweis auf `--as ducklake`); Typen außerhalb der Ossie-Abbildung.
- Vor der Freigabe des Exports steht ein Test mit einem unabhängig erzeugten Leser der Testdatenbank.

## D4 · Sicher öffnen (gilt auch für den bestehenden DuckLake-Leser)

- Private Kopie, nur lesend, externer Zugriff und Schreiben aus, keine Erweiterung installieren oder laden; `allow_persistent_secrets=False` schon beim Öffnen; Kopie auch nach Abbruch gelöscht.
- Nur feste Abfragen auf Systemmetadaten. Vor Abfragen auf Katalogtabellen wird nachgewiesen, dass es echte Basistabellen ohne generierte Spalten sind; ohne Nachweis keine Freigabe. Eine generierte Spalte liefert heute trotz Nur-Lese-Modus Werte aus gespeichertem SQL.
- Lokal werden nur Hauptdatei und zugehörige `.wal` kopiert. Quelle und Begleitdateien sind als `--out` gesperrt.

## D5 · Datei im Objektspeicher

- `--database` und `--catalog` dürfen ein abgeschlossenes Einzelobjekt unter der Wurzel sein (S3, S3-kompatibel, Azure, OneLake, GCS), geladen über den vorhandenen Speicherzugriff, nicht per `ATTACH`.
- Grenzen: Kataloge 64 MiB (`--max-metadata-bytes`), Datenbanken 512 MiB (`--max-database-bytes`); Budget und Verbrauch stehen im Befund.
- Größe und Identität werden vor dem Laden per HEAD geprüft, der GET ist an Version oder ETag gebunden, Antwortlänge und Identität werden danach erneut verglichen.
- `incomplete` ohne Bindung: zu groß, Identität nicht belegbar oder geändert, 403, 412, kurze Antwort, Zeitablauf, nicht lesbares Dateiformat, sowie eine `.wal` mit exakt diesem Namen vorhanden, neu erschienen oder nicht prüfbar (vor und nach der Prüfung abgefragt; keine Geschwister-Listings).
- Grenze: Eine nie hochgeladene `.wal` ist nicht erkennbar; der Befund beschreibt den Stand der Datei.

## D6 · DuckLake mit Daten im Objektspeicher

- Die Wurzel darf im Objektspeicher liegen, der Katalog lokal oder nach D5.
- Pfade werden nur lexikalisch aufgelöst: `data_path` gegen die Wurzel, weitere relative Teile gemäß `path_is_relative` gegen den Elternpfad. Absolute URIs müssen auf jeder Stufe dieselbe Speicheridentität und vollständige Präfixsegmente treffen (`lake/` ist nicht `lake2/`); aktive Dateien müssen zusätzlich unter dem Tabellenpfad liegen. `gs`/`gcs`, Azure-Konto und Container, `abfss`-Host sowie OneLake-Workspace, Item und `Files` werden ausdrücklich zugeordnet.
- Fremde Hosts, Query, Fragment, Traversal, Kodierungen und mehrdeutige Formen sind `blocked`, ohne den Pfad auszugeben. Eine URI aus dem Katalog öffnet nie einen neuen Zugang.
- Datendateien werden weder gelesen noch gelistet. Die übrigen Grenzen der DuckLake-Teilmenge bleiben.

## Nicht enthalten

Postgres-, SQLite- und MySQL-Kataloge; Zeilen lesen oder abfragen; ausführbares Binding (Spezifikation 0009; für DuckDB-Dateien und DuckLake dort später ergänzen).

## Abnahme

Synthetische Daten; Objektspeicher gegen die vorhandenen Loopback-Dienste, jede zugesagte Plattform nach 0002 C2.

1. DuckLake-Tabellen der echten Erweiterung (sonst Fixtures mit den dokumentierten Namen, offen ausgewiesen), getrennt: unpartitioniert mit Löschdatei; partitioniert **ohne** Löschdatei. Jede Rohdatei-Prüfung (Parquet, Gruppe, Hive, PyDala, auch mit `--files`/`--sample` und Altinventar) ist `blocked` ohne Range-Anfrage; Export eines alten Rohbefunds wird abgelehnt.
2. Gemischtes Inventar mit neuen Arten und unbeteiligter Parquet-Auswahl im Rundlauf.
3. `.duckdb` mit Tabelle, Sicht, DuckLake-Metadaten, generierter Spalte und nicht abbildbarem Typ: Befunde und Ablehnungen nach D3/D4; Quelle unverändert.
4. Loopback: Größenlimit (kein Body), Austausch zwischen HEAD und GET, `.wal`, 403, 412, Kurzantwort, Zeitablauf, unlesbare Dateiversion.
5. D6: lokaler und entfernter Katalog; fremder Bucket, fremdes Konto, `lake2/`, Traversal → `blocked` ohne Pfadecho.
6. Ordner ohne solche Dateien verhalten sich wie bisher.

## Vor der Umsetzung zu klären

Unbelegt: ob die DuckDB-Datei mit offener `.wal` zuverlässig erkannt wird, und wie echte Kataloge auf Azure und GCS ihre Pfade schreiben. Ob `mms2.duckdb` und `mms2.db` am echten See DuckLake-Kataloge sind, ist offen.

## Reihenfolge

D1 zuerst und allein (schließt das bestehende Risiko), dann D2–D4, dann D5, dann D6.
