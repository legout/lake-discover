# 0007 · Typweitung nach STRING

Revision 1, angenommen am 23.12.2026 („ja. typweitung“). Baut auf [0005](2026-12-21-0005-column-names-and-file-groups.md) und [0006](2026-12-22-0006-empty-columns-and-structured-findings.md) auf.

## Anlass

Am echten See ist `E0003` in `mms2_result_mnl_2025-11-05_14-26-1.parquet` ein `DOUBLE` mit 15 gesetzten Werten (null_count 0) und in `…_19-26-1.parquet` ein `STRING` mit 216 Texten. Das ist echte Typdrift im Quellsystem, keine leere Spalte (0006 greift nicht). Der Nutzer will, dass die Prüfung in diesem Fall nicht scheitert.

## Kriterien

**W1 · Opt-in.** Die Weitung gilt nur, wenn der Aufrufer sie verlangt (Python `widen="string"`, CLI `--widen string`). Ohne Angabe bleibt jeder Typkonflikt `blocked` wie bisher.

**W2 · Nur nach STRING.** Eine Spalte wird geweitet, wenn ihre typisierten (nicht leeren, E1) Typen genau ein `BYTE_ARRAY` mit logischem Typ `String` und sonst nur Zahlen (`INT32`, `INT64`, `FLOAT`, `DOUBLE`, mit oder ohne Ganzzahl-Annotation) oder `BOOLEAN` enthalten. Jede andere Kombination (z. B. `DOUBLE` gegen `TIMESTAMP`, zwei verschiedene Nicht-String-Typen ohne String) bleibt `blocked`.

**W3 · Ausweisen.** Der Befund bleibt `verified`, führt die Spalte aber mit `datatype: String`, `widened: true` und am Befund `widened: [{column, from: [Typnamen], to: "STRING"}]` (strukturiert, S1). Der Anzeigetext `reason` nennt die Weitung.

**W4 · Kein stiller Verlust.** Der Ossie-Export führt eine geweitete Spalte als `String` mit dem Ausdruck `CAST("<Name>" AS VARCHAR)` (Namen wie in 0005 gequotet) und vermerkt die Weitung in der Beschreibung des Feldes. Ein Leser, der die Weitung nicht kennt, sieht den Typ `String`.

**W5 · Validierung.** `validate_finding` prüft `widened` additiv (nur bei `widen`, Feld und Liste müssen übereinstimmen). Ältere Leser lehnen die neuen Schlüssel ab; die Dokumentation sagt das.

## Grenzen

Nur nach STRING; keine Weitung zwischen Zahlentypen, Zeitstempeln oder Dezimalzahlen; kein Lesen von Zeilen; Stichproben belegen nur die gelesenen Dateien. Ob ein Verbraucher (z. B. DuckDB mit `union_by_name`) die gemischten Dateien liest, belegt dieser Befund nicht: Der Ausdruck mit `CAST` ist die Brücke, ein Lauf gegen echte Dateien gehört nicht zur Abnahme.

## Abnahme

Synthetische lokale Dateien, erwartete Werte aus dieser Spezifikation:
1. `E` `DOUBLE` mit Werten in A, `STRING` in B, `widen="string"` → `verified`, `E` ist `String`, `widened`-Eintrag `{column: E, from: [DOUBLE], to: STRING}`, Export mit `CAST("E" AS VARCHAR)`.
2. Dasselbe ohne `widen` → `blocked` wie bisher.
3. `INT64`, `DOUBLE` und `STRING` in drei Dateien → `verified` mit `from` beider Zahlentypen.
4. `DOUBLE` gegen `TIMESTAMP` mit `widen` → `blocked`.
5. `BOOLEAN` gegen `STRING` → geweitet; `DOUBLE` gegen `DOUBLE` bleibt ungeweitet.
6. Leere `DOUBLE`-Spalte gegen `STRING` bleibt wie in 0006 (kein `widened`).
7. CLI und Python liefern dasselbe Dokument.
