# 0006 · Leere Spalten und strukturierte Befunde

Revision 1, angenommen am 22.12.2026 („super. so umsetzen“). Baut auf [0005](2026-12-21-0005-column-names-and-file-groups.md) auf.

## Anlass

Am echten See blockiert `raw/` (13.185 Dateien), weil Spalten wie `E0401` in einer Datei `DOUBLE` ohne Annotation und in einer anderen `BYTE_ARRAY STRING` sind. Die Vermutung des Nutzers: Die `DOUBLE`-Spalte ist dort komplett leer (Writer-Artefakt). Außerdem sind `evidence` und `reason` Freitext und schwer weiterzuverarbeiten.

## Kriterien

**E1 · Leer ist kein Typ.** Eine Spalte gilt in einer Datei als *leer*, wenn die Fußzeilenstatistik jeder Zeilengruppe belegt, dass alle Werte null sind (`null_count == num_values`, Statistik vorhanden). Gelesen wird nur die Fußzeile, nie Zeilen.

**E2 · Leer gegen typisiert ist verträglich.** Ist die Spalte in einer Datei leer und in einer anderen typisiert, führt kein Typkonflikt zum `blocked`. Der Befund übernimmt den Typ der typisierten Dateien, setzt `nullable: true` und nennt die leeren Dateien als Zahl (`empty_in`). Zwei verschiedene typisierte Typen bleiben `blocked`. Es gibt keine Typweitung.

**E3 · Überall leer ist unbestimmt.** Ist die Spalte in allen gelesenen Dateien leer, ist ihr Typ unbestimmt: `unknown: true`, kein Export als irgendein Typ. Ein Befund mit einer solchen Spalte ist nicht exportierbar; der Export nennt die Spalte.

**E4 · Fehlende Statistik.** Fehlt die Statistik einer Spalte in einer Datei, deren Typ mit einer anderen kollidiert, ist der Befund `incomplete` mit dem Grund „Statistik fehlt“ (nicht `blocked`). Ohne Kollision spielt die Statistik keine Rolle.

**S1 · Strukturierte Felder, additiv.** `evidence` und `reason` bleiben unverändert als Anzeigetext. Zusätzlich:
- Kandidat `file-group`: `name_families: [{pattern, count, first}]`.
- Befund mit Typkonflikt: `conflicts: [{column, a: {type, file}, b: {type, file}}]`.
- Feld: `empty_in` (Anzahl leerer Dateien) und `unknown`.

Namen nicht prüfbarer Spalten bleiben wie in 0005 zurückgehalten. Das Dokumentformat behält `version: 1`; ältere Leser ignorieren zusätzliche Felder (in der Dokumentation festhalten).

## Grenzen

Keine Typweitung (`DOUBLE` mit Werten gegen `STRING` bleibt `blocked`); kein Lesen von Zeilen; Stichproben belegen nur die gelesenen Dateien.

## Abnahme

Synthetische lokale Dateien (unabhängig berechnet, nicht aus der Implementierung kopiert):
1. Datei A: `E` komplett leer `DOUBLE`; Datei B: `E` Strings. → `verified`, `E` ist `STRING`, `nullable`, `empty_in: 1`.
2. Datei A: `E` `DOUBLE` mit Werten; Datei B: `E` Strings. → `blocked`, `conflicts` nennt `E`, beide Typen, beide Dateien.
3. `E` in allen Dateien leer. → `unknown`, Export abgelehnt mit Nennung von `E`.
4. Eine Datei ohne Statistik kollidiert → `incomplete` mit Grund.
5. Eine Gruppe mit drei Namensfamilien hat `name_families` mit Muster, Anzahl und erster Datei.
6. Notebook/CLI/Python liefern dieselben Dokumente.
