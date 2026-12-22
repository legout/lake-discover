# 0005 · Spaltennamen und Dateigruppen

Planrevision 1 zu [Spezifikation 0005, Revision 4](../specs/2026-12-21-0005-column-names-and-file-groups.md), zur Planung freigegeben am 21.12.2026 („ok. freigabe“). Die Kriterien dort sind maßgeblich; dieser Plan ändert sie nicht. **Als Plan angenommen am 21.12.2026; die Ausführung von M17 bis M20 ist mit demselben „ja“ („ja. angenommen und push“) freigegeben.** Commit, Push und Release bleiben eigene Schritte.

## Ausgangspunkt

- [inspection.py](../../src/lake_discover/inspection.py): die Feldnamenregel (Identifikatoralphabet, Groß- und Kleinschreibung) und die Zurückhaltung unprüfbarer Namen in Gründen; der Vergleich aller Footer mit der ersten Datei im `parquet-group`-Zweig; die Offline-Validierung mit exakten Schlüsseln und drei Status.
- [ossie.py](../../src/lake_discover/ossie.py): setzt bislang nur Anführungszeichen um den Namen.
- [inventory.py](../../src/lake_discover/inventory.py): Kandidatenarten, das Verbot von `format` an Präfixkandidaten und die Erkennung reiner Gruppen in `find` über ihre Einzeldateien.
- Tests: `test_inspect.py`, `test_repair.py` (Spaltenname mit signierter URL), `test_m10.py`, `test_find.py`, `test_export.py`. Begriffe in [CONTEXT.md](../../CONTEXT.md): Basisname, Namensfamilie und Stichprobe fehlen.

## Reihenfolge: M17 → M18 → M19 → M20

Jeder Schritt setzt den Nachweis des vorherigen voraus. Ein Verantwortlicher je Schritt inklusive CLI, Python, Dokumentation und Tests. Keine parallelen Änderungen an den gemeinsamen Verträgen.

### M17 · Spaltennamen (N1–N4)

**Ergebnis:** Jeder Parquet-Name steht im Befund; der Export leitet Kennungen und quotet korrekt; signierte Namen bleiben gesperrt.

1. Zuerst die Gegenprobe aus N4 als fehlschlagende Tests: eine Datei mit `487`, `order number`, `Messwert [mm]`, `orderNumber` und `a" + "b` wird `verified` mit allen fünf Namen; `a-b` und `a_b` werden `verified`, ihr Export als Ganzes abgelehnt; der Export liefert `c487`, `order_number`, `Messwert__mm_`, `orderNumber`, `a_____b` mit den Ausdrücken aus N4. Die bestehende Gegenprobe mit signierter URL bleibt `blocked`.
2. In `inspection.py` die Namensregel auf N1 umstellen, die Zurückhaltung in Gründen und die Sperre für signierte Namen beibehalten, die Offline-Validierung anpassen und die direkten Namensausgaben der Tabellenprüfer (`_delta.py`, `_iceberg.py`, `_ducklake.py`) derselben Regel unterwerfen.
3. In `ossie.py` die Kennung ableiten, eingebettete Anführungszeichen verdoppeln und bei Kennungskollision den gesamten Export ablehnen.

**Nachweis:** Die Tests aus Schritt 1 bestehen; CLI und Python liefern dieselben Dokumente; ein Leser 0.3.1 lehnt einen Befund mit `487` ab (in der Doku festgehalten, nicht als Test).

**Grenzen:** Partitionsschlüssel und Typabbildung unverändert; keine Typweitung.

**Nachweis (21.12.2026):** Umgesetzt in `9332e53`. `tests/test_column_names.py` prüft N4 über Datei, Export und CLI, die Ablehnung bei Kennungskollision und signiertem Namen sowie die drei Tabellenprüfer; die bisherigen Gegenproben in `test_repair.py` und `test_inspect.py` folgen der neuen Regel. Suite unter `tests/sandbox.sh`: 329 bestanden. Nicht gepusht.

### M18 · Familien im Inventar (G1, G2, G6)

**Ergebnis:** Der Scan führt Familienmitglieder nicht mehr als Einzeldateien, nennt die Familien im `evidence` und markiert reine Gruppen mit `format: parquet`.

1. Den synthetischen See aus der Abnahme der Spezifikation als Fixture (`raw/`, `misc/`, `spark/`) und Schritt 1 als fehlschlagende Tests: Familienmitglieder keine `file`-Kandidaten, `notes.parquet` einer, vier Familien mit Zahlen und Beispielen, `format: parquet` nur an `raw/` und `misc/`.
2. In `inventory.py` den Basznamen nach G2 bilden, Familienmitglieder von der Einzeldatei-Erfassung ausnehmen, das `evidence` und das Merkmal setzen.
3. `find --format parquet` auf das Merkmal umstellen; mit einem Inventar von 0.3.1 bleibt die Erkennung über die Einzeldateien. Tabelle und Suchdokument zeigen die Gruppe als eine Zeile; `--name` trifft nur den Kandidatenpfad.

**Nachweis:** Schritt 1 der Abnahme in Tabelle und Suchdokument; ein Inventar von 0.3.1 bleibt lesbar; Hive- und PyDala-Auswahl am Ordner `spark/` wie zuvor.

**Grenzen:** Nur Listing, kein Inhalt; keine automatische Auswahl aus Namen.

**Nachweis (21.12.2026):** Umgesetzt in `ef267bb` durch einen Orca-Worker (Claude Code, `claude-sonnet-5-5`), geprüft von Reviewer (`gpt-6.3-astra`) und Verifier (`gpt-6.1-terra`). `tests/test_families.py` (14 Tests) deckt Abnahme 1 ab, dazu eine geänderte Erwartung in `test_scan.py` (Wurzelgruppe mit zwei Parquet-Dateien trägt `format: parquet`). Suite unter `tests/sandbox.sh`: 343 bestanden. Zwei Feststellungen für M20: Der Rückfall für Inventare ohne Merkmal ist nur über `inventory.project()` erreichbar, die CLI hat keinen Eingang dafür; Basisnamen und Beispiele außerhalb des einfachen Alphabets erscheinen als `<name withheld>`. Der einzige Review-Befund dazu wurde zweimal korrigiert, das zweite Mal ohne weitere Runde (Owner-Entscheid). Nicht gepusht.

### M19 · Auswahl, Stichprobe, Bindung (G3–G5)

**Ergebnis:** `--files` und `--sample` in CLI und Python, vier Status mit `sample` und `missing_in`, Export nur aus `verified`.

1. Schritte 2 bis 10 und 12 der Abnahme als fehlschlagende Tests an der Fixture, in der Reihenfolge Status, Stichprobenindizes, Vereinigungsschema, Minimum an Treffern, Fremdeintrag und Mitglied mit neuem und altem Inventar.
2. In `inspection.py` und `cli.py` die Optionen validieren (leerer Glob, `sample` außerhalb 2 bis 1000, Optionen ohne `--as parquet-group`, Auswahl kein `file-group`-Kandidat: Exit 2 vor jedem Zugriff), nach dem erneuten Listing entscheiden, die Stichprobe nach der Indexregel lesen, das vereinigte Schema bilden und die vier Status schreiben.
3. Offline-Validierung und Export: `sampled` und widersprüchliche `missing_in` ablehnen; Befunde ohne `sample` und `missing_in` bleiben gültig.

**Nachweis:** Alle Tests aus Schritt 1 bestehen; ein Budgetstopp während der Stichprobe ergibt `incomplete` mit leeren Listen; Exit-Codes wie in der Tabelle G5.

**Grenzen:** Drei Bereiche je gelesener Datei; keine automatische Budgeterhöhung; keine Zusage von Kosten oder Laufzeit.

**Nachweis (22.12.2026):** Umgesetzt in `71540fd` durch einen Orca-Worker (Claude Code, `claude-sonnet-5-5`), Reviewer `gpt-6.3-astra` und Verifier `gpt-6.1-terra`. `tests/test_selection.py` (47 Tests) deckt die Abnahme 2 bis 12 ab: voller Lesen, Stichprobenindizes, Vereinigungsschema mit `missing_in`, vier Status, Minimum an Treffern, Fremdeintrag, Familienmitglied mit neuem und altem Inventar, Offline-Validierung, Export, PyDala und Hive unverändert. Suite unter `tests/sandbox.sh`: 390 bestanden. Drei Review-Befunde: die Offline-Validierung akzeptierte eine nachweislich leere Schnittmenge (behoben), ungültige Optionen wurden erst nach Inventar-I/O erkannt (behoben), und alte Inventare mit nur einem Ordner mit Fremdeintrag sind von neuen nicht unterscheidbar (Owner-Entscheid: Exit 2 akzeptieren und dokumentieren; Spezifikation Revision 5). Beide Korrekturen bestanden das Delta-Re-Review, die Verifikation endete mit „verified“. Nicht gepusht.

### M20 · Begriffe, Doku, Notebook, Prüfung am echten See

**Ergebnis:** Die Begriffe stehen im Glossar, die Doku beschreibt das neue Verhalten, und das Notebook zeigt den Weg von der Vorschau zum Export.

1. `CONTEXT.md`: Basisname, Namensfamilie, Stichprobe.
2. `docs/reference/cli.md` (Optionen, Exit-Codes, Abschnitt zu Gruppen), `documents.md` (Status, Felder, Merkmal), `support.md`, `python.md`, `README.md`; `CHANGELOG.md` unter Unreleased.
3. Notebook: ein Schritt Familien (Tabelle), ein Schritt `--files` mit `--sample`, ein Schritt volle Prüfung mit gesetztem Budget und Export.
4. Prüfung am echten See innerhalb der Live-Validierung: die drei Familien von `raw/` mit `--sample`, danach eine vom Owner benannte Familie vollständig mit gesetztem Budget und Export.

**Nachweis:** `zensical build --strict` und die CI sind grün; am echten See steht mindestens ein `verified`-Befund einer Familie mit Export.

**Grenzen:** Commit, Push und Release 0.4.0 sind eigene Schritte.

## Abnahme innerhalb jedes Schritts

Kleine synthetische Dateien mit verschiedenen Schemata; erwartete Werte aus der Spezifikation, nicht aus der Implementierung. Vor jedem Schritt steht der fehlschlagende Test, nach jedem Schritt der Nachweis. Bei fehlender Machbarkeit zur Spezifikation zurückkehren.

## Checkpoint

- Vokabular: Basisname, Namensfamilie und Stichprobe werden in M20 im Glossar erfasst.
- Entscheidungen: kein ADR nötig; die Vertragsänderungen stehen in der Spezifikation.
- Verhalten: Quelle ist Spezifikation 0005, Revision 4.
- Unsicherheit: keine offene; die drei Festlegungen des Entwurfs sind mitfreigegeben.

Planning Contract v1, Katalogrevision unbekannt. Plan angenommen; Ausführung freigegeben, ein Schritt nach dem Nachweis des vorherigen.
