# 0011 · DuckDB-Katalog-Export: eine View je verifiziertem Datensatz

Status: **Revision 2 (nach unabhängigem Review), angenommen am 23.12.2026** („0011 Rev 2 freigabe. Vorher M28“). Wunsch vom 23.12.2026: nach der Analyse eines Präfixes direkt eine DuckDB-Datei mit Views für die Datensätze erzeugen. Übernimmt die Lese-Regeln aus [0009](2026-12-23-0009-executable-source-binding.md), braucht dessen Umsetzung aber nicht.

## K1 · Aufruf und Ziel

- CLI `export duckdb BEFUND... --out ZIEL.sql|ZIEL.duckdb`. Python nur `export_sql(findings) -> str`; die Bibliothek schreibt nichts.
- `.sql` ist offline: nur die Befunde, kein Speicher, kein DuckDB-Import.
- `.duckdb` ist die **einzige Ausnahme von „Export ist offline“** (0001) und nur in der CLI; die Doku sagt das.
- Das Ziel liegt außerhalb jeder lokalen Wurzel, wird nie überschrieben oder ergänzt, in einer neuen temporären Datei im Zielordner gebaut und erst nach vollem Erfolg ohne Überschreiben an seinen Platz gelegt. Temporäre Datei und `.wal` werden immer entfernt. `--out -` ist für `.duckdb` abgelehnt.
- Ein Befund, der nicht `verified` ist, doppelte View-Namen (ohne Groß-/Kleinschreibung), ein Datensatz ohne typisierte Spalte oder ein abgelehnter Fall lehnen den **ganzen** Export ab.

## K2 · View

- Name ist der Datensatzname. Spalten sind die ausdrücklich aufgezählten Befundspalten mit ihren Parquet-Namen. Alle Bezeichner stehen in `"` mit Verdopplung, alle Zeichenketten mit verdoppeltem `'`.
- Quelle ist immer die **exakte Dateiliste** des Befunds, nie ein Glob. Die View beschreibt damit den geprüften Stand.
- Gelesen wird mit `union_by_name=true` und `hive_partitioning=false`, auch bei Delta. Ausnahme Hive-Layout: `hive_partitioning=true` mit allen Partitionsschlüsseln als `VARCHAR` in `hive_types`.
- Geweitete Spalten als `CAST(... AS VARCHAR)`. Spalten mit unbestimmtem Typ lehnen ab; mit `--unknown skip` fehlen sie, und die Ausgabe nennt sie.
- Verlustfrei oder gar nicht: Eine Spalte mit `empty_in > 0`, deren Typ nicht `String` ist, lehnt ab (eine leere Datei mit anderem Typ könnte Werte runden). Das gilt, bis die Befunde die Typen leerer Dateien festhalten (0009 B3).

## K3 · Unterstützte Datensätze

| Befund | View |
|---|---|
| Parquet-Datei, Parquet-Gruppe | Dateiliste |
| Hive-Layout | Dateiliste, Partitionsspalten aus dem Pfad |
| Delta ohne Partitionsspalten | die aktiven Dateien |
| Delta partitioniert, Iceberg, DuckLake, PyDala | abgelehnt |

Iceberg und DuckLake ordnen Spalten über Feld-IDs zu; nach einer Umbenennung entstünde still `NULL`.

Abgelehnt wird außerdem, wenn:

- Wurzel, Pfad, Partitionssegment oder Dateiname `*`, `?`, `[` enthält (bei S3 auch `#`);
- ein `name=wert`-Ordner in Wurzel oder Pfad **oberhalb** des Datensatzes wie eine Befundspalte heißt (nur relevant bei Hive-Layout);
- zwei Partitionsschlüssel sich nur in der Schreibweise unterscheiden;
- die Wurzel weder lokal noch S3 ist.

## K4 · `.sql`

`CREATE VIEW`-Befehle; bei S3 davor ein Kommentar, welches Secret der Ausführende selbst anlegt. Keine Werte von Endpoint, Profil oder Schlüssel.

## K5 · `.duckdb`

- Die Datei enthält nur die Views.
- **Wurzel und Verbindung gibt der Aufrufer an** (dieselben Optionen wie bei `inspect`); sie müssen zu `root` und `connection` jedes Befunds passen. Ein Endpoint kommt nie allein aus einem Befund.
- Das Secret wird mit gebundenen Parametern angelegt, nie als SQL-Text, temporär im Speicher (`allow_persistent_secrets=False`). Keine Erweiterung wird nachgeladen; fehlt `httpfs`, meldet der Export das.
- Jede Meldung wird vor der Ausgabe um Key-ID, Secret, Token und Endpoint (Host und Port) bereinigt.
- Das Anlegen läuft unter den Budgets `deadline_s` und `call_timeout_s`; bei Ablauf wird abgebrochen und nichts geschrieben.
- Benötigt den Extra mit DuckDB.

## Grenzen

- Geänderte oder gelöschte Dateien wirken sofort bzw. lassen die View scheitern; neue Dateien erscheinen nicht.
- Pfade und Bucketnamen stehen in der Ausgabe.
- Eine Delta-Spalte, die in keiner aktiven Datei steht, lässt das Anlegen der View scheitern (bei `.sql` erst beim Ausführen).
- Große Gruppen: lange Dateilisten und viele Fußzeilen je Abfrage. Nicht gemessen.
- Die `.duckdb` ist nur mit der erzeugenden DuckDB-Hauptversion geprüft.
- Kein automatisches Prüfen aller Kandidaten eines Präfixes.

## Abnahme

Synthetische Daten, S3 nur auf Loopback; erwartete Werte aus den Quelldateien.

1. Lokale Befunde (Datei; Gruppe mit Weitung und in der ersten Datei fehlender Spalte; Hive; Delta) → `.sql` und `.duckdb`; Zeilen und Werte je View stimmen. Delta und Parquet liegen unter einem Ordner `area=42` und haben eine Spalte `area`.
2. Nachträglich ergänzte Datei oder Spalte erscheint nicht; Datensatzname `order` funktioniert.
3. Ablehnungen, je ohne Ausgabe: alle Fälle aus K1–K3, darunter Glob-Zeichen mit ähnlich benannter Nachbardatei, großes `INT64` neben leerem `DOUBLE`, vorhandenes Ziel und Ziel in der Wurzel.
4. S3-Loopback: `.duckdb` entsteht; Datei enthält weder Schlüssel noch Endpoint; bei erzwungenem 403, 500, Verbindungsfehler und fehlerhaftem Secret enthält die Meldung sie ebenfalls nicht.
5. `.sql` entsteht ohne Anfrage und ohne `import duckdb`.

## Offen für den Eigentümer

Soll ein Sammelschritt folgen, der alle Kandidaten eines Präfixes mit festem Budget prüft und daraus den Katalog baut? Er ist hier nicht enthalten.
