# 0009 · Ausführbares Binding für Parquet-Gruppen (lake-discover → Ariadne)

Status: **Revision 2 (nach unabhängigem Review), angenommen am 23.12.2026** („ok. fix first und M24 umsetzen“). Revision 1 wurde am 23.12.2026 angenommen („Spec 0008 und 0009 freigeben“); die Befunde haben Kriterien geändert. Entschieden bleibt: lake-discover schreibt den Pfad; der erste Schritt deckt lokale und S3-Wurzeln ab.

## Anlass

Ein exportiertes Modell besteht Ariadnes Ossie-Validator, erzeugt aber keine Sicht: `source` ist ein logischer Name (`g`). Gemessen mit DuckDB 2.0.1:

| Fall (zwei Dateien) | `read_parquet('…/*.parquet')` | mit `union_by_name=true` |
|---|---|---|
| Spalte fehlt in der späteren Datei | Fehler | ok |
| Spalte fehlt in der ersten Datei | ok, **Spalte fehlt stillschweigend** | ok |
| `DOUBLE` (leer oder mit Werten) vor `STRING` | Fehler | ok, `VARCHAR` |

Ariadne liest heute nur `read_parquet('<ein Pfad>')` ohne Optionen und nur lokale Dateien.

## lake-discover

**B1 · Opt-in.** `export_ossie(..., bind=True)`, CLI `export ossie --bind`. Ohne Angabe bleibt `source` der logische Name wie bisher.

**B2 · Form und Auswahl.** `source: read_parquet('<Wurzel>/<Pfad>/<Glob>')`, `'` verdoppelt, der Wurzelpunkt `.` entfällt. Neue Gruppenbefunde speichern die Auswahl ausdrücklich (`selection`: der `files`-Glob, `null` = ganze Gruppe; `files` ist schon die Dateiliste); fehlt der Schlüssel, ist nur der gebundene Gruppenexport gesperrt. Ganze Gruppe: `*.parquet`; einzelne Datei: ihr Pfad.

**B3 · Ablehnen statt raten.** Der ganze Export scheitert mit Begründung, wenn: eine Datei des Befunds nicht auf den Glob passt; der Glob bei DuckDB nicht dasselbe trifft wie beim Prüfen (nur `*` und `?` im Dateinamen; kein `**`, keine `[...]`; bei S3 kein `?`); Wurzel oder Pfad Glob-Zeichen enthalten; die Auswahlart weder Parquet-Gruppe noch Parquet-Datei ist; eine Spalte nicht verlustfrei als ihr befundeter Typ gelesen werden kann (leere Spalte mit anderem Typ, etwa leeres `DOUBLE` neben `INT64` oder leeres `DATE` neben `INT64`; der Befund hält das fest).

**B4 · Keine Verbindungsdaten im Modell.** Es stehen nur Pfad bzw. `s3://bucket/prefix` darin, nie Endpoint, Region, Profil oder Schlüssel. Die CLI- und Doku-Ausgabe nennt, dass `--bind` die Wurzel offenlegt.

## Ariadne

**A1 · Werte und Namen wie befundet.** Gebundene Quellen werden mit `union_by_name=true` und ohne Hive-Automatik gelesen (ein Ordner `area=42` darf keine Spalte überschreiben), in Sicht und Profil. Jedes im Kontext genannte Feld ist unter seiner Ossie-Kennung abfragbar (`c487` für `487`); physische Namen werden sicher zugeordnet, Kollisionen abgelehnt. Bestandsprojekte ändern sich nur, wo Schemata abweichen.

**A2 · S3 nur nach lokaler Freigabe.** Die lokale, nicht eingecheckte Konfiguration nennt erlaubte Präfixe `s3://bucket/prefix/` mit AWS-Profil, Endpoint, Region, URL-Stil und optional CA-Datei. Freigaben werden vor jeder Auflösung geprüft und auf die Auswahl begrenzt. Eine Quelle außerhalb bekommt keine Sicht und keinen Netzzugriff. Endpoint und Profil kommen nie aus Modell oder Seiten. Nur das benannte Profil, ohne Fallback; HTTPS, bei eigener CA genau diese Datei.

**A3 · Fremdes SQL bleibt eingeschlossen** (Abfragen, Modellchecks, Metriken). Es liest nur registrierte Quellen: lokal bleiben exakte `allowed_paths`. Verbindung mit `allow_persistent_secrets=False`, Secret nur im Speicher, `enable_external_access=false`, Konfiguration gesperrt. Secret-DDL und Secret-Inspektion (`CREATE`/`DROP SECRET`, `duckdb_secrets()`) werden **vor** der Ausführung abgelehnt; `lock_configuration` allein reicht nicht.

**A4 · Kein Laden aus dem Netz, keine Lecks.** Fehlt `httpfs`, meldet Ariadne das mit dem Installationsbefehl und lädt nichts. S3-Fehler werden vor Ausgabe und Trace bereinigt (DuckDB nennt sonst die Key-ID).

**A5 · Remote heißt nur abfragen.** Die S3-URI bleibt im Kontext unverändert, im Trace steht sie ohne Seitenhash. `verify`, `add` und die Beziehungserkennung öffnen kein S3, auch in gemischten Projekten; `verify` meldet „remote, nicht geprüft“.

## Grenzen

- Das Binding ist **kein Schnappschuss**: Neue Dateien, die auf den Glob passen, werden mitgelesen und wurden nie geprüft.
- `SELECT *` zeigt auch Spalten, die der Export ausgelassen hat (`unknown="skip"`).
- Keine Hive-, Delta-, Iceberg- oder DuckLake-Bindungen; kein Azure, OneLake, GCS.
- Keine Änderung an Knowflake: Es verarbeitet keine Tabellendaten.

## Abnahme

Nur synthetische Daten; S3 gegen einen lokalen HTTPS-S3-Dienst auf Loopback mit eigener CA. Erwartete Werte aus den Quelldateien.

1. Lokale Gruppe unter einem Ordner `area=42` mit fehlender Spalte in der ersten Datei, `DOUBLE`/`STRING`, leerer Spalte und Spalte `487`: Sicht, Spalten, Zeilenzahl und Werte stimmen, `c487` ist abfragbar.
2. Dasselbe über S3 mit freigegebenem Präfix und richtiger CA; falsche CA und fehlendes `httpfs` scheitern ohne Download.
3. Quelle außerhalb der Präfixe, Nachbarpräfix, `..` und nicht registrierte Nachbardatei → keine Sicht bzw. abgelehnt, keine Anfrage am Dienst.
4. Abfrage- und Check-SQL mit `duckdb_secrets()`, `CREATE OR REPLACE`/`DROP SECRET`, `SET` → abgelehnt; ein erzwungener 403 zeigt keine Key-ID in Ausgabe oder Trace.
5. Ohne `--bind` bleibt die Ausgabe byte-gleich; Bestandsprojekte ohne Schemaabweichung liefern dieselben Ergebnisse.
6. Alle B3-Fälle lehnen ab, auch `a*` neben einer fremden Familie nimmt nichts Ungeprüftes mit.
7. `verify` und `add` in einem gemischten Projekt: null Requests.

## Vor der Umsetzung zu klären

- **Belegt:** Nachbarpräfix und `..` werden gesperrt, wenn `allow_persistent_secrets=False` gesetzt ist. Eine Verzeichnisfreigabe allein lässt aber nicht registrierte Nachbardateien lesen; eine CA-Datei braucht eine eigene Pfadfreigabe.
- **Unbelegt:** ob S3 mit Glob ohne Verzeichnisfreigabe lesbar ist (sonst: exakte Dateiliste freigeben oder in Ariadne auflösen), TLS und Profil am echten Endpoint, Last mit 13.000 Dateien.

## Reihenfolge

lake-discover 0.4.0 (bestehender Stand) kann unabhängig davon veröffentlicht werden. B1–B4 folgen als 0.5.0; Ariadne A1–A5 bekommen dort eine eigene Spec, die auf diese verweist.
