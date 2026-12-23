# 0008 · Gleichwertige Ganzzahl-Schreibweisen

Revision 1, angenommen am 23.12.2026 („blocked … INT32 INTEGER(32,true) … INT32 without annotation“, Aufforderung, den Fall nicht scheitern zu lassen). Baut auf [0005](2026-12-21-0005-column-names-and-file-groups.md) auf.

## Anlass

Am echten See ist `inspectionModuleId` in `raw/mms2_results_2024-10-16_15-35-3.parquet` `INT32 INTEGER(32,true)` und in `raw/mms2_results_2024-05-25_5-35-4.parquet` `INT32` ohne Annotation. Beides ist nach dem Parquet-Format dasselbe: ein vorzeichenbehaftetes 32-Bit-Integer. Der Vergleich nach Schreibweise meldet trotzdem `blocked`.

## Kriterien

**I1 · Gleichwertig, nicht gleich geschrieben.** Beim Vergleich der Typen derselben Spalte sind gleichwertig: `INT32` ohne Annotation und `INT32 INTEGER(32,true)`; `INT64` ohne Annotation und `INT64 INTEGER(64,true)`. Die Gleichwertigkeit gilt nur für vorzeichenbehaftet und volle Breite. Nicht gleichwertig bleiben `INTEGER(8|16,*)`, `INTEGER(32,false)`, `INTEGER(64,false)` und jede andere Kombination (z. B. `INT32` gegen `INT64`).

**I2 · Kein Konflikt, keine Weitung.** Gleichwertige Schreibweisen lösen weder `blocked` noch einen `widened`-Eintrag aus. Der Ossie-Datentyp ist in beiden Fällen derselbe wie bisher (über `map_datatype`); gibt es einen Unterschied, wird er behoben, bevor dieser Schritt abnimmt.

**I3 · Befund.** Das Feld führt `physical` und `logical` der ersten typisierten Datei (die Schreibweise der Datei, in der die Spalte zuerst auftaucht, wie bisher). `conflicts` und Gründe enthalten keine Paare gleichwertiger Typen.

## Grenzen

Keine neue Typweitung; kein Lesen von Zeilen. Dezimal-, Zeit- und Zeitstempeltypen bleiben, wie sie sind.

## Abnahme

Synthetische lokale Dateien:
1. A: `int32` ohne Annotation (pyarrow `int32` ohne Annotation lässt sich über ein Schema mit `INT32` ohne Logical Type nicht direkt schreiben; Worker wählt einen Weg, z. B. `use_compliant_nested_type` oder `pq.write_table(..., store_schema=False)` und prüft die Footer-Notation), B: `INTEGER(32,true)` → `verified`, kein `widened`, kein Konflikt. Gleiches für 64.
2. `INT32` plain gegen `INT64` → `blocked`; `INTEGER(32,true)` gegen `INTEGER(32,false)` → `blocked`; `INTEGER(16,true)` gegen `INT32` plain → `blocked`.
3. Mit `widen="string"` bleiben gleichwertige Paare ungeweitet.
4. CLI und Python liefern dasselbe Dokument.
