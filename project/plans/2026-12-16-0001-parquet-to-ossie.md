# 0001 · Implementierungsplan: Parquet bis Apache Ossie

**Planrevision 1 · als Plan angenommen, nicht zur Ausführung freigegeben.** Owner-Entscheidung vom 16.12.2026 im Dialog „Plan 0001“: „Plan annehmen“ für M1–M5, Entwurf SHA-256 `42096db36749576f1d33d65d6c4c32ba4029d1cb251fc4bd049cba88adbc5129`.
Grundlage: [Spezifikation 0001, Revision 1](../specs/2026-12-16-0001-parquet-to-ossie.md), vollständig freigegeben zur Planung durch die Owner-Antwort „Freigeben und planen“ am 16.12.2026 (Entwurf `8d63c98f…`, vollständige SHA-256 im Spezifikationskopf). Die Kriterien dort sind maßgeblich; dieser Plan ändert sie nicht.

**Reihenfolge: M1 → M2 → M3 → M4 → M5.** Zuerst eine einzelne Datei vom Listing bis zum validierten Modell bringen. Danach vergrößert Hive die geprüfte Dateimenge, nicht die Schnittstelle des Exporters. Ein Implementierer verantwortet jeweils den gesamten Schritt einschließlich Python, CLI, Tests und Nutzungsbeispiel. Keine parallelen Änderungen an gemeinsamen Verträgen. Jeder Schritt setzt den Nachweis des vorherigen voraus.

## Ausgangspunkt und Grenzen

- [Scan](../../src/lake_discover/inventory.py): Delimiter-Listing, Markerprüfung und Zeitgrenzen weiterverwenden. Der MVP verliert einzelne Namen, liefert bei gesetztem Store-Unterpfad dessen Präfix mit, bevorzugt beim Markerkonflikt Delta und plant mit `gather` eine ganze Ebene auf einmal ein.
- [CLI](../../src/lake_discover/__init__.py): öffnet auch andere URLs, übernimmt Root und Endpoint ungeprüft, schreibt direkt ins Ziel und signalisiert Teilinventare nicht über den Exit-Code. Auch die Listingfehler enthalten heute Backendtext. Diese Grenzen vor dem ersten Inhaltszugriff schließen.
- Die [zehn MVP-Szenarien](../../tests/test_scan.py) sind der Ausgangspunkt, nicht der v1-Vertrag. `inspect`, Befundleser und Export fehlen. Der Listing-Spike (lokal) belegt weder Footer-Ranges noch die kombinierte CLI. Die Ossie-Voruntersuchung (lokal) prüfte einen anderen Erzeuger.
- Vor späterer Ausführung Freigabe und Arbeitsstand klären: beim Planen kein Commit, Projektdateien untracked. Bestehende Arbeit erhalten, keine automatische Bereinigung oder Veröffentlichung. Nur synthetische Quellen. Die Startertexte zum früheren Spike sind kein Ausführungsauftrag.

## M1 · Ein sicheres, auswählbares Inventar erzeugen

**Ergebnis:** `scan` liefert über beide öffentlichen Einstiege dieselben v1-Kandidaten. Bezug: Z1, S1–S4, P1–P5, A2, A3, A5, A6 (Scan-Anteile).

1. Zuerst den fehlenden Einzelfund als fehlschlagenden Test zeigen: `actual.parquet` neben `budget.parquet` muss auch unter einem Store-Präfix zwei eindeutige relative Ziele liefern. Bestehende Store-basierte Tests am internen Listing weiterverwenden; öffentliche Aufrufe und README im selben Schritt auf Wurzeln umstellen. Keine zweite öffentliche API für v0 behalten.
2. In `open_root` und dem CLI-Einstieg P2 und P4 durchsetzen. Direkt `LocalStore` bzw. `S3Store` verwenden. Vor Zugriff klären, wie die installierte obstore-Version lokale Symlinks und Endpoint-Overrides behandelt; bei fehlender Begrenzung nicht einfach der URL-Auflösung vertrauen. Namen und Fehler nur aus zulässigen Bestandteilen bilden. Dokument vollständig serialisieren und neues Ziel ohne Überschreiben veröffentlichen.
3. `classify`, `_visit` und `_confirm` an die Prioritäten und Stopps aus S1/S2 angleichen. Dateieinträge separat erzeugen. `_Budget` und Breitensuche so begrenzen, dass auch Markerbestätigung, Wartezeiten, nicht gestartete Pfade und Abbruch stimmen. Keine abgeleiteten HTTP-Zähler.

**Nachweis:** Mit `uv run --locked pytest -q tests/test_scan.py` die bestehenden Gegenproben auf v1 beziehen. Zusätzlich die echte CLI mit temporärer Wurzel aufrufen, beide Ausgaben wieder einlesen und mit dem Inventarbeispiel in Abschnitt S3 vergleichen (Testwurzel einsetzen, Zeitwerte ausnehmen). Bei einem Aufruf für zwei Unterordner genau beide als unbesucht sehen; beim letzten nötigen Aufruf kein falsches `incomplete`. Marker hinter vielen Namen und beide Marker zusammen dürfen keine Dateien freigeben. Bei `concurrency=0`, nicht endlicher Deadline und signierter URL darf keine Anfrage starten. Simulierten 403 mit Testtoken, Symlink nach außen und bereits belegtes Ziel über Ausgabe, stderr, Exit-Code und erhaltene Zielbytes prüfen. Echte Pagination folgt in M5.

## M2 · Eine Parquet-Datei nachweislich nur über Metadaten prüfen

**Ergebnis:** `inspect` erzeugt für `finance/actual.parquet` einen separaten Befund oder eine eindeutige Ablehnung. Bezug: Z1, I1, I3, I4, O1 (Typen und Namen), P1–P5, A2, A3, A5, A6, A8 (Auswahl und Prüfung).

**Zuerst das technische Risiko klären.** Mit einer selbst erzeugten Datei mit bekannter Dezimalspalte nachweisen, dass der optionale Decoder nur die drei Bereiche aus I3 braucht. Eine zweite, gezielt beschädigte Kopie mit falscher Längenangabe muss scheitern. Erster Kandidat: PyArrow-Metadatenleser auf einem isolierten Speicherpuffer, nie an einem Store, Dateipfad oder einer URL. Physische Breite, logische Parameter, Nullbarkeit und nicht unterstützte Formen müssen unterscheidbar bleiben. Eine reine Konvertierung zum DataFrame- oder Arrow-Schema reicht nicht. Erst nach diesem Nachweis und Lizenz-/Python-Kompatibilitätsprüfung die passende optionale Abhängigkeit in [pyproject.toml](../../pyproject.toml) und Lockfile aufnehmen. Wenn kein Decoder die Grenze einhält: M2 anhalten, Befund vorlegen; kein stiller Voll-Download.

- Dokumentprüfung und exakte Auswahl vor Speicherzugriff, getrennt von der laufzeitgebundenen Verbindung. Den Weg ab der Wurzel mit denselben Markerregeln wie M1 neu prüfen. Ein gesperrter Nachbar darf die Prüfung nicht verhindern, eine Lücke auf dem gewählten Weg dagegen schon.
- Über obstore Größe und Identität aus der frischen Beobachtung nutzen. Bereich, Rückgabemetadaten, tatsächliche Länge und Budget einschließlich Body prüfen, bevor Bytes an den Decoder gelangen. Keine automatische Bereichszusammenfassung. Nur die in I4 zulässige Schema- und Bindungsinformation übernehmen. Die Typabbildung muss später auch ohne Decoder validierbar sein.
- `inspect` im Paket und in der CLI anschließen. Dokumentleser und Dateiausgabe für YAML/JSON teilen. Keine gespeicherte Auswahl oder Quelle verändern. Den Installationshinweis für das Extra am tatsächlichen Einstieg prüfen.

**Nachweis:** Öffentliche Prüfung mit bekanntem Feld aus I4, anderem Arbeitsverzeichnis, gesperrtem Nachbarn und nicht gewählter Schwesterdatei. Operationen mit benannten Objekten und exakten Intervallen gegen die Fixture-Größe und die unabhängig bekannte Footergrenze prüfen. Bei nachträglichem Marker kein Range-GET; bei 403 auf dem Weg kein Erfolg. Fehlerfälle an ihrer Grenze: v0, doppelte Schlüssel, fremde Verbindung und ungültiger Pfad vor dem ersten Aufruf; übergroße Länge vor dem dritten Bereich; geänderte Identität, falsche Range oder Timeout ohne Teilbindung. Bei Abbruch keine Hintergrundarbeit und kein neues Ziel.

## M3 · Ersten Durchlauf mit Offline-Export abschließen

**Ergebnis:** Aus dem echten Einzeldatei-Befund entsteht ein validierter Ossie-Entwurf. Bezug: Z2 (Einzeldatei), O1, P1, P2, P4, A7, A8 (Export).

- `export_ossie` und `export ossie` an denselben strikten Befundleser anbinden. Vor der Ausgabe alle Eingänge einschließlich Namen, Bindungen und Typen prüfen. Keine Storage- oder Decoder-Initialisierung. Keine Übernahme von SQL aus dem Befund.
- Den CLI-Weg aus Z2 zunächst nur für `actual` durchlaufen. In einem zweiten Aufruf das I4-Beispiel exportieren. Beide Ergebnisse gegen O1 prüfen. Das Modell muss den logischen Namen enthalten; die Datei bleibt ausschließlich im Befund.

**Nachweis:** Quellzugriff für den Export unterbinden. Die **tatsächlich ausgegebenen YAML-Bytes** mit [Validator](https://github.com/apache/ossie/blob/225f0d1b666db3e32137b899aff8777097f5d960/validation/validate.py) und [Python-SDK](https://github.com/apache/ossie/tree/225f0d1b666db3e32137b899aff8777097f5d960/python) vom selben Pin `225f0d1b666db3e32137b899aff8777097f5d960` in getrennter Prüfumgebung laden. Ohne `expression` muss der Validator ablehnen. Bei `sales` neben `Sales`, ungültigem Typ, Inventar statt Befund oder negativem Zweitbefund weder Teilmodell noch neue Datei. JSON-Schema allein ersetzt A7 nicht. Falls die gepinnte Prüfumgebung fehlt, A7 als offen melden.

## M4 · Eine vollständige Hive-Auswahl als ein Dataset prüfen

**Ergebnis:** Der lokale Durchlauf Z2 funktioniert für beide Auswahlen ohne zweiten Exportpfad. Bezug: Z2, I1–I4, S2, O1, P3, P4, A1 lokal, A3, A4, A5.

- Die Einzeldateiprüfung aus M2 um die Mengenermittlung nach I2 erweitern. Zuerst alle Zweige und Marker prüfen, dann erst für **jede** ermittelte Datei den vorhandenen Footerpfad verwenden. Kein neues Budget pro Blatt. Geordnete Schlüssel, nicht abgeleitete Werte, und exakte Dateipfade in den Befund übernehmen.
- Gegen das erste Schema vollständig vergleichen, nicht nur den Ossie-Typ. Der gemeinsame Export muss ohne erneutes Listing funktionieren. CLI-Beispiel mit beiden Befunden und der expliziten Bindung dokumentieren.

**Nachweis:** Mit den vier synthetischen Dateien aus A1 den vollständigen CLI-Weg lokal ausführen. Ein unabhängiger Testleser öffnet relativ zur Testwurzel nur die in den Befunden aufgelisteten Dateien: Summen **10** und **50**, nicht **910**. Gleiches Modell bei JSON- und YAML-Eingaben. In A4 muss falsche Tiefe ohne Footerzugriff scheitern, abweichende Skala auch in der letzten Datei trotz identischem `Decimal`. Zusätzlich späten Marker, Fremddatei, nur eine Partition sowie Budgetende unmittelbar vor dem letzten Footer unterscheiden. Ein `verified`-Teilbefund ist in keinem Fehlerfall zulässig.

## M5 · S3-Verhalten und ausgeliefertes Paket belegen

**Ergebnis:** Nur hier werden reale HTTP-Seiten und die installierten Paketvarianten abgenommen. Bezug: Z1–Z2, S1–S4, I1–I4, O1, P1–P5, A1 auf MinIO, A2, A3, A5, A6 (Transport), A8 (Installation).

- Ein lokal gebautes Wheel in zwei sauberen Umgebungen verwenden: Core und Core mit `parquet`. Installierte Version und Importpfad prüfen; nicht aus dem Quellbaum testen. Mit Core allein scannen, vorhandenen Befund offline exportieren und den fehlenden Decoder bei gültiger Auswahl ohne Quellzugriff nachweisen. Keine Dev-Abhängigkeiten als verdeckte Laufzeitvoraussetzung.
- Den Weg aus Z2 mit frischen synthetischen Objekten auf einem isolierten Loopback-MinIO und Dummy-Zugangsdaten ausführen. Fixture-Aufbau aus der Messung ausschließen. Wie im Listing-Spike LIST von Objekt-GET trennen; nur Methode, synthetischen Pfad, Bereich und Status erfassen. Schlüssel und Objektidentitäten vor/nach dem Produktlauf vergleichen. Keine echten Konten, privaten Endpunkte oder dauerhaften Dienste.
- Späten Marker über die erste echte Seite hinaus platzieren, 403 und verzögerte Antwort kontrolliert simulieren. Für den Scan null Objekt-GET/HEAD, für die Prüfung nur erlaubte Bereiche ausgewählter Dateien und kein Schreiben. Endpoint abschalten, beide Befunde mit dem Core exportieren. Mit M4 die logischen Modelle und relativen Dateilisten vergleichen, nicht die backendabhängigen Wurzeln oder Laufzeiten. HTTP-Zahlen nicht mit logischen Aufrufen gleichsetzen. Testumgebung anschließend entfernen.

**Abschluss:** Die README muss den geprüften Installations- und Migrationsweg sowie die tatsächlich belegten Grenzen wiedergeben. Fehlende MinIO-, Decoder- oder Validator-Evidenz ausdrücklich offenlassen. Keine Zusage für AWS, Azure oder GCS aus diesem Ergebnis.

## Übergabe

[Begriffe](../../CONTEXT.md) und [ADR 0001](../adr/0001-standalone-obstore.md) decken die bestätigten Entscheidungen ab. Für M1 ist keine weitere Produktentscheidung offen. M2 entscheidet die Decoder-Eignung anhand I3, nicht den Funktionsumfang. Wenn eine Grenze nur mit geändertem Verhalten einzuhalten ist, den betroffenen Schritt stoppen und die Spezifikation erneut abstimmen. Planning Contract v1, lokale SKILL.md SHA-256 `b597cb33cdd306f7acbc879b35078fb7fa5249cbacf9c67d85baea590a1d2855` (Katalogrevision unbekannt).

Der erste separat zu beauftragende Schritt ist M1. Die Annahme des Plans ist keine Beauftragung von Implementierung, Tickets, Zugriff auf externe Daten, Commit oder Veröffentlichung.
