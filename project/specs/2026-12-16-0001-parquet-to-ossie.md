# 0001 · Von der Scan-Wurzel zum Apache-Ossie-Modell

**Revision 1 · für die Planung freigegeben.** Owner-Entscheidung vom 16.12.2026 im Dialog „Spezifikation“: „Freigeben und planen“ für den vollständigen Entwurf SHA-256 `8d63c98f715a7c0a89d12ae8f44d83b21153af5a43af48630729d239e248fcf1` (Z1–Z2, S1–S4, I1–I4, O1, P1–P5, A1–A8). Dies ist der Zielvertrag, nicht der Stand des [Scan-MVP](../../README.md). [Implementierungsplan 0001](../plans/2026-12-16-0001-parquet-to-ossie.md).

[Begriffe](../../CONTEXT.md) · [Speicherentscheidung](../adr/0001-standalone-obstore.md) · Listing-Messungen (lokal) · Ossie-Voruntersuchung (lokal)

## 1. Was ein Anwender erhält

**Z1 · Grenze.** Ein Mensch oder Skript findet ab **einem** lokalen Verzeichnis oder S3-Präfix physische Kandidaten, prüft ausgewählte Parquet-Dateien oder Hive-Datasets und erzeugt daraus einen neuen logischen Modellentwurf. Abnahme lokal und mit synthetischem MinIO, nicht pauschal für Cloudanbieter. Python ≥3.12, async für Speicherzugriffe, obstore und PyYAML im Core, Standardbibliothek für CLI und JSON. Nur `inspect` darf ein optionales Extra `lake-discover[parquet]` verlangen. Kein Server, Katalog, LLM oder verpflichtender DataFrame-, SQL- oder Ossie-Stack.

**Z2 · Drei unabhängige Schritte.** Beispiel: Unter `/lake` liegen `finance/actual.parquet`, `finance/budget.parquet` und `sales/year=2025/month=01/a.parquet` sowie `sales/year=2026/month=02/b.parquet`. Ausgaben entstehen außerhalb von `/lake`.

```sh
lake-discover scan /lake --format json --out inventory.json
lake-discover inspect /lake inventory.json --path finance/actual.parquet --name actual --out actual.yaml
lake-discover inspect /lake inventory.json --path sales/ --name sales --out sales.yaml
lake-discover export ossie actual.yaml sales.yaml --model finance --out finance.ossie.yaml
```

1. `scan` liest nur Namen und LIST-Metadaten. Beide Finanzdateien sind einzeln auswählbar. `sales/` ist ein **Hinweis**, noch keine bestätigte Dateimenge.
2. Jedes `inspect` prüft genau eine explizite Auswahl neu. Das Inventar bleibt unverändert. `actual.yaml` bindet eine Datei, `sales.yaml` genau zwei. Niemand liest den Footer von `budget.parquet`.
3. `export ossie` arbeitet offline nur mit den genannten Befunden. Das Modell enthält genau `actual` und `sales`. Die Befunde bleiben die physischen Bindungen. Ein Verbraucher muss die logischen Quellen selbst bereitstellen.

**Nicht enthalten:** automatisches Vereinigen oder Benennen, Datei-Globs als Auswahl, Sampling von Zeilen, Profiling, Rekonstruktion von Delta-/Iceberg-Ständen, andere Inspect-Formate, Azure/OneLake/GCS, Katalogpflege, Bearbeiten bestehender Modelle, PyDala2-Export, Agent Skill oder Veröffentlichung. Kein Beweis der fachlichen Zusammengehörigkeit, Unveränderlichkeit oder Lesbarkeit aller Datenseiten.

## 2. Inventar und Erkennung

### S1 · Reichweite des Scans

Pro besuchtem Präfix ein vollständiges Delimiter-Listing, zusätzlich bei Bedarf ein Marker-Listing. Kein Objekt-GET, HEAD oder rekursiver Glob. Erst **nach allen Seiten** klassifizieren. Ein LIST per HTTP GET ist kein Objekt-GET. Breitensuche ab Tiefe 0. Die folgende Tabelle gilt von oben nach unten. Die Regeln gelten auch an der Wurzel.

| Direkter Befund | `kind` und `status` | Weiteres Verhalten |
| --- | --- | --- |
| Delta- und Iceberg-Hinweis zugleich | `conflict / blocked` | Beide Hinweise belegen, stoppen. |
| `_delta_log/` | `delta / candidate` bei mindestens einem direkten Namen `^[0-9]{20}\.json$`, sonst `delta-marker / blocked` | Nur das Log listen. Temporärdateien und Checkpoints sind kein Commit-Nachweis. |
| Direktes `*.metadata.json` oder `metadata/` | `iceberg / candidate` bei direktem Treffer oder Treffer im Markerordner, sonst `iceberg-marker / uncertain` | Ordner nur bei fehlendem direktem Treffer listen. |
| Nur Unterordner, alle `key=value` mit demselben Schlüssel | `hive / candidate`, bei nur einem Ordner `hive / uncertain` | Schlüssel und Anzahl vermerken, hier stoppen. Auch der schwache Hinweis ist explizit prüfbar. |
| Nur Unterordner, alle Namen passen auf `^[0-9]+(-[0-9]+)*$` | `numeric / uncertain` | Stoppen, keine Schlüssel erfinden. |
| Nur Dateien | `file-group / candidate` | Jede Datei separat erfassen. Die Gruppe ist keine Auswahl. |
| Dateien und Ordner oder uneinheitliche Partitionshinweise | `mixed / candidate` | Direkte Dateien einzeln erfassen und alle Unterordner durchlaufen. |
| Nur sonstige Ordner | `unknown / candidate` | Alle Unterordner durchlaufen. |
| Keine Kinder | `empty / uncertain` | Leer und nicht vorhanden sind per LIST nicht immer unterscheidbar. |

Ein Hive-Segment hat genau ein `=` und zwei nichtleere Teile. Unterschiedliche Schlüssel oder eine Mischung aus erkennbaren Partitionen und sonstigen Ordnern sind uneinheitlich. Namen werden nicht als Typen oder Geschäftsbegriffe interpretiert.

**S2 · Markerschutz.** Schon ein Markerhinweis sperrt den ganzen betroffenen Teilbaum für Einzeldateien und Hive, auch ohne Bestätigung, bei Fehler oder Limit. Keine Rohdatei-Kandidaten darunter. Bei fehlgeschlagener Bestätigung bleibt die vermutete Art (`delta` oder `iceberg`) mit Fehlerstatus erhalten. Die Schutzgrenze beginnt an der ausdrücklich gewählten Wurzel. Ein Anwender darf nicht innerhalb einer bekannten Tabelle starten, wenn er deren darüberliegende Marker berücksichtigen will.

### S3 · Inventar v1

YAML und JSON repräsentieren dasselbe JSON-kompatible Objekt. Pflichtfelder, exemplarische Werte für einen vollständigen Lauf mit zwei Dateien:

```yaml
version: 1
type: inventory
generated: '2026-12-16T15:00:00+00:00'
root: /lake/finance
connection: {store: file, ref: null, endpoint: null}
status: complete
reason: null
listing_only: true
budget: {max_calls: 1000, max_depth: 25, deadline_s: 120, call_timeout_s: 30, concurrency: 8}
used: {calls: 1, elapsed_s: 0.01}
unvisited: []
candidates:
  - {path: ., kind: file-group, status: candidate, children: 2, evidence: ['2 files']}
  - {path: actual.parquet, kind: file, format: parquet, status: candidate, evidence: ['.parquet']}
  - {path: budget.parquet, kind: file, format: parquet, status: candidate, evidence: ['.parquet']}
```

- `generated`: ISO 8601 in UTC. `root`: absoluter lokaler Verzeichnispfad oder `s3://bucket/prefix/`. `connection`: Speicherart `file|s3`, optionaler öffentlicher Referenzname und expliziter S3-Endpunkt als reine Origin, sonst jeweils `null`. Kein Verbindungsprofil.
- Pfade sind eindeutig relativ zur **Scan-Wurzel**, unabhängig vom Store-Präfix. `.` steht für die Wurzel, Ordner enden auf `/`, Dateien nicht. Dateien haben `kind: file`; `format` ist `parquet` für die Endung `.parquet` ohne Rücksicht auf Großschreibung, sonst `unknown`. Das ist keine Inhaltsprüfung.
- `children` zählt direkte Dateien plus Ordner jedes erfolgreich gelisteten Präfixes, sonst fehlt es. Ein Hive-Hinweis enthält zusätzlich `partition_keys` mit dem einen beobachteten Schlüssel. `evidence` ist eine nichtleere Liste sicherer Begründungen (Muster, Anzahlen oder Fehlerklasse); Wortlaut frei. Bei sicher erkanntem HTTP-Fehler zusätzlich `http_status` als Zahl. Nie Evidenztext maschinell als Auswahl auswerten.
- Kandidaten und `unvisited` aufsteigend nach Pfad in Unicode-Codepunkten, Wurzel zuerst. Für dieselben Beobachtungen keine Abhängigkeit von der Reihenfolge eintreffender Antworten. Zeitangaben sind variabel.

**S4 · Abdeckung.** `complete` heißt: alle nach S1 nötigen Listings waren vollständig. Ein gesperrter Marker oder ein leeres Ergebnis allein macht den Lauf nicht unvollständig. Nie von Scan-Abdeckung auf ein geprüftes Schema schließen.

Bei 403 `denied`, bei bestätigtem 404 `not-found`, bei sonstigen Listingfehlern oder Aufruf-Timeout `error`, bei Budgetabbruch `incomplete`. Kein Fehler wird zu `empty`. Bei fehlendem Erstlisting `kind: unknown`. Unabhängige Geschwister weiter prüfen, solange das Budget reicht. Jeder dieser Fehler ergibt insgesamt `incomplete` mit nichtleerem `reason` und verwertbaren bisherigen Treffern. `unvisited` enthält genau die bekannten, erforderlichen, nicht begonnenen Präfixe einschließlich ausgelassener Markerprüfungen, keine geratenen Nachfahren. Ein fehlgeschlagenes Listing zählt als begonnen. Bei `complete`: `reason: null`, `unvisited: []`.

## 3. Prüfung, Export und öffentliche Schnittstellen

### I1 · Nur die gewählte Quelle erneut öffnen

`inspect` verlangt Wurzel, Verbindungsangaben, Inventar, exakten Kandidatenpfad und logischen Namen. Nur `file/parquet` mit Status `candidate` oder `hive` mit `candidate|uncertain`. Keine implizite Auswahl einer Gruppe oder eines Kindes unterhalb eines Stopps. Vor Speicherzugriff Dokument, Pfad, Name und Übereinstimmung der kanonischen Wurzel und Verbindung prüfen. Nur die Angaben des Aufrufers öffnen, nie eine URL aus dem Dokument.

Auch bei `inventory.status: incomplete` zulässig: Ab der Wurzel alle Vorfahren und den gewählten Eintrag neu per LIST prüfen. Für eine Datei genügt das Listing ihres Elternordners samt Weg dorthin. Keine unbeteiligten Geschwister öffnen. In jedem Schritt muss derselbe Weg nach S1 weiterhin zulässig sein. Neu entdeckte Marker, verschwundene Ziele, geänderte Kandidatenart oder verweigerter Zugriff verhindern die Freigabe. Nicht dem gespeicherten Status vertrauen. Maßgeblich ist die **jetzt** unter dem gewählten Pfad vorgefundene Menge, nicht ein vermuteter Snapshot vom Scan.

### I2 · Hive ist eine ausdrückliche Mengenentscheidung

Vor dem ersten Footer alle Verzeichnisse der Auswahl listen und auf Marker prüfen. Jede Verzweigung besteht ausschließlich aus Hive-Segmenten, jedes Blatt ausschließlich aus mindestens einer Parquet-Datei. Alle Blattpfade haben dieselbe positive Tiefe und dieselbe geordnete Schlüsselfolge ohne Wiederholung. Werte bleiben Teil des Pfads, etwa `01`, nicht die Zahl 1. Kein Überspringen von Fremddateien, leeren Zweigen oder Sidecars. Ein Konflikt sperrt die gesamte Auswahl. Kein `**/*.parquet` und keine automatische Teilmenge.

### I3 · Schema aus Metadaten

Pro ausgewählter Datei nur Größen-/Identitätsmetadaten und begrenzte Bereiche für [Parquet-Kennung, Trailer und deklarierte File Metadata](https://github.com/apache/parquet-format/blob/master/README.md#file-format) lesen. Für Größe N: `[0,4)`, `[N-8,N)`, dann `[N-8-L,N-8)` für die little-endian Länge L. Beide Kennungen `PAR1`, N ≥ 12, 0 < L ≤ N−12 und innerhalb des Footerlimits, bevor der Metadatenbereich angefordert wird. Keine kompletten Objektanforderungen, kein Vorlesen von Datenblöcken, keine Ausweichstrategie bei ignorierten Ranges. Falsche Antwortbereiche, abgeschnittene, verschlüsselte oder unlesbare Footer liefern kein geprüftes Schema. Bei beschädigten Dateien kann der deklarierte Bereich falsch sein; keine Zeilen dekodieren. Keine Statistikwerte, Samples oder freien Datei-Metadaten speichern.

Alle Footer müssen für eine Freigabe übereinstimmen: nichtleere, geordnete flache Spalten mit identischem Namen, physischem Typ, logischem Typ samt Parametern und Nullbarkeit. Kompression, Zeilengruppen und Statistiken sind keine Schemaunterschiede. Keine Typanpassung. Verschachtelte, wiederholte oder nicht abbildbare Felder und Namenskollisionen (auch mit Partitionsschlüsseln) sperren die Auswahl. Änderungen von Größe, Version, ETag oder Änderungszeit, soweit zwischen LIST und Lesen beobachtbar, machen die Prüfung unvollständig. Keine atomare Snapshot-Garantie über mehrere Objekte.

### I4 · Eigenständiger Prüfbefund v1

Beispiel für `sales/` mit einer physischen Spalte. Die Aufrufzahlen sind illustrativ.

```yaml
version: 1
type: inspection
generated: '2026-12-16T15:05:00+00:00'
root: /lake
connection: {store: file, ref: null, endpoint: null}
path: sales/
kind: hive
name: sales
status: verified
reason: null
budget: {max_calls: 1000, max_depth: 25, deadline_s: 120, call_timeout_s: 30, concurrency: 8, max_footer_bytes: 16777216}
used: {calls: 12, elapsed_s: 0.03, range_bytes: 984}
partition_keys: [year, month]
files: [sales/year=2025/month=01/a.parquet, sales/year=2026/month=02/b.parquet]
fields:
  - {name: amount, physical: INT64, logical: 'DECIMAL(12,2)', nullable: false, datatype: Decimal}
```

- `verified`: genau die vollständig geprüften, eindeutigen relativen Dateien in Pfadreihenfolge, Schlüssel in Pfadreihenfolge, Felder in Footerreihenfolge. Für `kind: file` ist `files` genau `[path]`, `partition_keys: []`. Physischer Typ nach Parquet, inklusive Länge bei fester Breite. Logischer Typ in Parquet-Notation mit Parametern oder `null`, äquivalente ältere Annotationen normalisiert.
- `blocked`: nachgewiesener Marker-, Layout-, Namens-, Format- oder Schemakonflikt. `incomplete`: fehlender Zugriff, fehlende oder wechselnde Quelle, falscher Antwortbereich, abgebrochene/fehlgeschlagene Übertragung oder Budgetgrenze. Jeweils nichtleerer sicherer Grund mit Fehlerklasse, keine Teilbindung: `files`, `partition_keys` und `fields` leer. Der erste hindernde Befund genügt. Erneute Prüfung startet frisch.
- Der Befund ist eine Beobachtung, keine signierte Bescheinigung. Offline lässt sich die Vollständigkeit gegenüber dem aktuellen Lake nicht erneut beweisen.

### O1 · Direktes Apache Ossie

Ziel ist [Core 0.3.0.dev0](https://github.com/apache/ossie/blob/225f0d1b666db3e32137b899aff8777097f5d960/core-spec/spec.md) samt [Ausdruckssprache](https://github.com/apache/ossie/blob/225f0d1b666db3e32137b899aff8777097f5d960/core-spec/expression_language.md), keine Zusage für andere Versionen. Das Ergebnis **nur** aus dem obigen Befund:

```yaml
version: 0.3.0.dev0
name: finance
datasets:
  - name: sales
    source: sales
    fields:
      - name: amount
        expression: {sql: '"amount"'}
        datatype: Decimal
```

- Ein oder mehrere valide `verified`-Befunde in Eingabereihenfolge. Modellname explizit. Je ein Dataset mit `name = source` gleich dem logischen Namen. Nur physische Felder, `expression.sql` jeweils der doppelt gequotete Spaltenbezeichner, kein durchgereichter Ausdruck. Keine Pfade, Partitionen als virtuelle Spalten, Credentials, Schlüssel, Rollen, Beziehungen, Metriken oder erfundenen Beschreibungen.
- Bewusst eingeschränkte Namen für Modell, Dataset und Spalte: `[A-Za-z_][A-Za-z0-9_]{0,127}` als Volltreffer. Eindeutigkeit ohne Beachtung der Großschreibung je Modell für Datasets und je Dataset für Felder. Bei Konflikt keine stillen Umbenennungen.
- Logische Annotation hat Vorrang: STRING → `String`, INTEGER → `Integer`, DECIMAL → `Decimal`, DATE → `Date`, TIME → `Time`, TIMESTAMP mit UTC-Anpassung → `DateTimeTz`, ohne → `DateTime`. Ohne Annotation nur BOOLEAN → `Boolean`, INT32/INT64 → `Integer`, FLOAT/DOUBLE → `Float`. Andere oder widersprüchliche Kombinationen nicht freigeben. Keine Ableitung aus Werten.
- Befunde vor Export inklusive Status, Bindungsform und Typabbildung prüfen. Kein Scan-Inventar als Ersatz. Bei einem ungültigen Eingang oder doppelten Dataset-Namen scheitert der **gesamte** Export ohne Teilmodell. Keine Anfrage an die Quelle und kein Bedarf an Parquet-Extra, Ariadne oder Ossie-SDK.

### P1 · Python und CLI

Die vier Befehle in Z2 zeigen alle Pflichtargumente. `export ossie` verlangt nach dem Unterbefehl mindestens eine lokale Befunddatei. Entsprechende öffentliche Aufrufe im Paket `lake_discover` (Beispiel, keine Implementierung):

```python
inventory = await scan("/lake")
report = await inspect("/lake", inventory, path="sales/", name="sales")
model = export_ossie([report], model="finance")
```

Python erhält und liefert reine Dictionaries, schreibt nichts und ändert seine Eingaben nicht. CLI liest lokale Inventare und Befunde als je ein UTF-8-Dokument (YAML oder JSON). Nur einfache JSON-Werte, eindeutige Schlüssel, keine Objektkonstruktoren, nichtendlichen Zahlen oder rekursiven Referenzen. Unbekannte Versionen, Dokumenttypen, Felder und unzulässige Kombinationen ablehnen. Zeitstempel und Pfade sind Strings. `scan` und `inspect`: `--format yaml|json` (Standard YAML), `export ossie`: nur YAML. Alle: `--out FILE`, Standard `-` für stdout.

**P2 · Quelle und Ausgabe.** Lokaler Verzeichnispfad oder lokales `file:///`, alternativ `s3://bucket[/prefix]` (`s3a` als Eingabealias). Keine freie URL-Auflösung. `--connection-ref` ist ein nicht geheimer Name (`[A-Za-z_][A-Za-z0-9_-]*`), kein Dateiname oder Resolver. `--endpoint-url` nur für S3, HTTPS-Origin ohne Benutzerinfo, Pfad, Query oder Fragment. HTTP nur für Loopback mit explizitem `--allow-http`. Keine stillen Endpoint-Überschreibungen aus der Umgebung. S3-Zugangsdaten ausschließlich zur Laufzeit aus der Umgebung, keine Credential-Argumente. Wie bei featherBI (Vergleich: `896c2a4:src/featherbi/connections.py`) sind Name und Zugangsdaten getrennt; hier genau eine Wurzel statt einer Scope-Liste, keine Profilauflösung, kein Import und kein Lesen fremder Konfiguration.

Wurzel-URIs mit Benutzerinfo, Query oder Fragment ablehnen. Keine signierten URLs, Zugangsdaten, rohen Backendfehler oder ungefilterten CLI-Eingaben in Artefakten oder Diagnosen. Keine mehrdeutigen relativen Segmente, absoluten Auswahlpfade, Traversal, kodierten Trenner oder Umdeutung von Objektnamen als URLs. Lokale Symlinks nicht verfolgen. Nicht sicher darstellbare Einträge nicht ausgeben, betroffenen Bereich als unvollständig melden. Inventare enthalten reale Namen und sind nicht zur Veröffentlichung bestimmt.

Nur angeforderte lokale neue Dateien außerhalb lokaler Quellen, weder Überschreiben noch Sidecars. Erst nach vollständiger Serialisierung bereitstellen; bei Fehler oder Abbruch kein angebrochenes Zieldokument hinterlassen. Stdout nur für ein Dokument, Diagnosen auf stderr. Bei unterbrochenem Stream sind bereits übertragene Bytes nicht rückholbar.

### P3 · Gemeinsame Grenzen

Optionen für `scan` und `inspect`; Python-Schlüsselwörter wie die CLI-Namen mit Unterstrichen statt Bindestrichen, Zeitwerte mit zusätzlichem `_s`. Nicht gesetzte Verbindungsparameter `None`, `allow_http=False`.

| CLI | Standard | Bedeutung pro Aufruf des Werkzeugs |
| --- | ---: | --- |
| `--max-calls` | 1000 | Gestartete logische Speicheroperationen, einschließlich Fehler, Bestätigungen, HEAD und Range-GET bei Prüfung. |
| `--max-depth` | 25 | Größte gelistete Verzeichnistiefe ab Wurzel, einschließlich Markerordner. |
| `--deadline` | 120 | Sekunden für den gesamten Speicherdurchlauf, monotone Zeit. |
| `--call-timeout` | 30 | Sekunden je Speicheroperation inklusive Body, höchstens die Restzeit. |
| `--concurrency` | 8 | Gleichzeitig laufende Speicheroperationen. |
| `--max-footer-bytes` | 16777216 | Nur `inspect`: maximale deklarierte Metadatenlänge L pro Datei in Bytes. |

Zähler positive Ganzzahlen, Tiefe auch 0, Sekunden endlich und positiv. Vor I/O prüfen. Ein erschöpftes Budget stoppt neue Arbeit, die es überschreiten würde; genau am Limit vollständig abgeschlossene Arbeit bleibt gültig. Deadline beendet ausstehende Wartevorgänge. `used.calls` zählt gestartete Aufrufe, `elapsed_s` die verstrichenen Sekunden und `range_bytes` die Summe angeforderter Bereichslängen, nicht den Verkehr auf der Leitung. Keine HTTP-, Kosten-, Gesamtlaufzeit- oder RAM-Garantie: interne Seiten und Retries, breite Listings und das Inventar selbst kosten zusätzlich. Die Anzahl gleichzeitig eingeplanter Speicherarbeiten muss durch `concurrency` beschränkt bleiben, nicht durch die Breite eines Listings.

**P4 · Ergebnis und Fehler.** CLI: 0 für `complete`, `verified` oder erfolgreichen Export; 3 für ausgegebenes `incomplete` oder einen `blocked`-Prüfbefund; 2 bei ungültigem Aufruf, Eingabedokument, Auswahl oder Exportkonflikt; 1 bei fehlendem Extra, Ein-/Ausgabefehler ohne Ergebnis oder internem Fehler; 130 bei Benutzerabbruch. Bei 1, 2 und 130 kein neues Ergebnis. Python liefert auch negative Befunde und Teilinventare als Daten; ungültige Argumente/Dokumente → `ValueError`, fehlendes Extra → `ImportError`, Abbruch → `CancelledError` weiterreichen, keine verwaisten Hintergrundaufgaben.

**P5 · Wechsel vom MVP.** Kein stilles Upgrade von Version 0: Dateinamen und verlässliche Relativpfade können fehlen. Version 0 mit Hinweis auf erneuten Scan ablehnen. Die bisherige Store-basierte Scan-Funktion ist kein stabiler öffentlicher Vertrag; v1 nutzt dieselbe explizite Wurzel wie die CLI. Bisherige lokale und S3-Scan-Beispiele mit neuen Ausgabepfaden bleiben nutzbar. Neue Exit-Codes, engerer Backendumfang, einzelne Datei-Einträge und Hive-Einzelhinweise in der Nutzungsdokumentation kenntlich machen.

## 4. Abnahme am öffentlichen Verhalten

Die Kennungen oben sind die Kriterien der Revision. Diese Gegenproben konkretisieren sie; sie ersetzen nicht die Regeln. Für A1 enthalten alle vier Dateien ausschließlich die Spalte aus I4. Synthetische Beträge: actual 10, budget 900, sales 20 und 30. Ein unabhängiger lokaler Testleser muss mit den Bindungen 10 bzw. 50 ergeben, nicht 910. Nur der Testleser darf dafür Zeilen lesen.

| ID | Ausgangslage und Aktion | Unabhängig erwartetes Ergebnis |
| --- | --- | --- |
| A1 | Z2 lokal und auf synthetischem MinIO, identische Finanzschemata, Scan als YAML und JSON | Vier genannte Quelldateien, aber nur drei in den zwei Bindungen. Scan nur LIST; Prüfung nur ausgewählte Metadatenbereiche. Export bei abgeschaltetem Store mit genau zwei Datasets. Keine Quelländerung. |
| A2 | 1100 Zahlenordner vor `_delta_log/`, einmal mit 20-stelligem Commit, einmal nur `.json.tmp`; ferner leeres Iceberg-Indiz und beide Marker | `delta`, `delta-marker`, `iceberg-marker`, `conflict` gemäß S1. Keine Rohdateien. Ein später hinzugekommener Marker verhindert auch mit altem Inventar jeden Footerzugriff. |
| A3 | Neben `sales/` liefert `locked/` 403; anderer Lauf mit leerem Listing | Erster Scan Exit 3 mit `denied`, `sales/` nach vollständiger Neuprüfung freigabefähig. 403 auf dessen Weg verhindert Freigabe. Leer dagegen `uncertain`, kein 404. |
| A4 | `year=2025/month=01/a.parquet` neben `year=2026/b.parquet`; alternativ gleiche Tiefe und nur im letzten Footer Decimal-Skala 3 statt 2 | Erster Scan darf Hive vermuten. Prüfung sperrt die ganze Auswahl, einmal vor Footerzugriff, einmal wegen Schemaabweichung. Keine Teilbindung. |
| A5 | Ein Wurzel-LIST mit zwei gewöhnlichen Unterordnern bei `max_calls=1`; separat zu großer Footer, Timeout und Abbruch | Ein Aufruf, beide Ordner unbesucht, Exit 3. Kein übergroßer Bereich. Timeout nicht leer; externer Abbruch ohne neues Ziel. Null Parallelität und NaN-Deadline vor Speicherzugriff ablehnen. |
| A6 | Gleicher See über abweichendes Arbeitsverzeichnis; manipulierte Auswahl `../x`, fremde Origin, signierte URL, Token im simulierten 403-Text, vorhandene Ausgabedatei | Kanonische Wurzel und relative Pfade bleiben eindeutig. Kein fremder Zugriff, kein Token in Ausgabe oder Fehler, bestehende Bytes unverändert. |
| A7 | Export aus I4, dann ohne Feldausdruck als Negativkontrolle; zusätzlich zweimal `sales` und `Sales` oder ein unvollständiger Befund | Original vom [gepinnten Validator](https://github.com/apache/ossie/blob/225f0d1b666db3e32137b899aff8777097f5d960/validation/validate.py) und [SDK](https://github.com/apache/ossie/tree/225f0d1b666db3e32137b899aff8777097f5d960/python) akzeptiert, Negativkontrolle vom Validator abgelehnt. Konflikt oder Teilbefund: kein Modell. Logische Gültigkeit ist kein Nachweis ausführbarer Bindung. |
| A8 | Nur Core installiert, Version-0-Inventar und gültiger v1-Befund verfügbar | Scan und Offline-Export funktionieren ohne Extra. v0 verlangt neuen Scan. Prüfung mit gültiger Auswahl ohne Extra nennt Installationsweg, ohne Quellzugriff. |

**Übergabe.** Begriffe in CONTEXT, Speicherentscheidung in ADR 0001. Weitere Festlegungen sind beobachtbares Verhalten dieser Revision, keine zusätzliche Technologieentscheidung. Die genaue Footer-Bibliothek ist offen; sie muss I3 ohne eigenen Speicherzugang erfüllen. Ist das nicht möglich, Vertrag nicht still auf Voll-Downloads lockern. Die Freigabe gilt nur für die Planung, nicht für Ausführung oder Veröffentlichung. Planning Contract v1, lokale SKILL.md SHA-256 `b597cb33cdd306f7acbc879b35078fb7fa5249cbacf9c67d85baea590a1d2855` (Katalogrevision unbekannt).
