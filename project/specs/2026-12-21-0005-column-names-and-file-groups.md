# 0005 · Spaltennamen und Dateigruppen

Revision 5 · Zur Planung freigegeben am 21.12.2026 („ok. freigabe“), einschließlich der drei Festlegungen unten; am 22.12.2026 um die Owner-Entscheidung zu alten Inventaren in G3 ergänzt. Nach dem Hinweis des Owners (eine Dateigruppe nur bei kompatiblem Schema nach Stichprobe und/oder gleichem Basisnamen), nach Review (gpt-6.3-astra, 12 Befunde) und dessen Nachprüfung überarbeitet; deren drei Restpunkte sind eingearbeitet. [Plan](../plans/2026-12-21-0005-column-names-and-file-groups.md). Baut auf [0001](2026-12-16-0001-parquet-to-ossie.md) und [0003](2026-12-16-0003-dataset-formats.md) auf und ersetzt dort: die Feldnamenregel (N), G1 und G2 (G), die Einzeldatei-Erfassung reiner Gruppen aus S1 (G1), die exakte Schemaübereinstimmung für `parquet-group` aus I3 (G4) und T5 für `sampled` (G5). G gilt nur für `parquet-group`: Hive und flaches PyDala behalten die vollständige Prüfung und den exakten Schemavergleich; die drei PyDala-Sidecars bleiben unverändert. Owner-Entscheidungen vom 21.12.2026: Spaltennamen außerhalb des Identifikatoralphabets erlauben; Dateigruppen in zwei Stufen erkennen und kompakt darstellen; ohne Typweitung; Mitgliedsdateien einer Familie einzeln nicht auswählbar. [Begriffe](../../CONTEXT.md) und [ADR 0001](../adr/0001-standalone-obstore.md) gelten weiter.

## Ausgangslage

Erster echter See (Profil `lodl`, Befunde in lokaler Forschung): `raw/` ist eine reine Parquet-Gruppe mit 13.185 Dateien in drei Namensfamilien (`…_<Zeitstempel>.parquet`). Der Scan führt alle 13.185 als eigene `file`-Kandidaten. Zwei Familien blockieren an einer Spalte mit Namen `487`. Die dritte ist seit 0.3.1 verifizierbar. Gebunden wird eine Gruppe heute nur als Ganzes und nur mit identischen Schemata.

## N · Spaltennamen

**N1** Jede Spalte steht im Befund unter ihrem Parquet-Namen (`name`), unverändert, auch mit Ziffern, Leerzeichen oder Sonderzeichen. `blocked` bleibt bei leerem Namen, Steuerzeichen, mehr als 1024 Zeichen, zwei Spalten, die sich nur in der Groß- und Kleinschreibung unterscheiden, und bei einem Namen, den die heutige Regel für Objektnamen zurückhält (eine erkennbare signierte URL oder ein Signatur- oder SAS-Parameter). Diese Sperre gilt für den Befund, seine Offline-Validierung und den Export bei jeder Prüfart, auch für die direkten Namensausgaben der Tabellenprüfer. Gilt für Datei, Hive, `parquet-group`, `pydala`, Delta, Iceberg und DuckLake. Partitionsschlüssel aus Verzeichnisnamen behalten ihre heutige Regel.

**N2** Für den Ossie-Export erhält jedes Feld eine Kennung: der Name selbst, wenn er zu `[A-Za-z_][A-Za-z0-9_]{0,127}` passt, sonst deterministisch abgeleitet. Jedes andere Zeichen wird `_`; beginnt das Ergebnis mit einer Ziffer, wird `c` vorangestellt; gekürzt wird auf 128 Zeichen. Der SQL-Ausdruck ist der Parquet-Name in doppelten Anführungszeichen, eingebettete doppelte Anführungszeichen werden verdoppelt; nichts anderes als der Bezeichner steht im Ausdruck. Zwei Felder mit derselben Kennung, ohne Groß- und Kleinschreibung unterschieden, lehnen den gesamten Export ab, auch neben weiteren gültigen Befunden. Die Ableitung passiert beim Export; der Befund bleibt unverändert.

**N3** Gründe nennen solche Namen weiterhin nicht wörtlich; die heutige Zurückhaltung bleibt.

**N4** Gegenprobe. Eine Datei mit den Spalten `487`, `order number`, `Messwert [mm]`, `orderNumber` und `a" + "b` ist `verified` und führt alle fünf Namen. Der Export enthält `c487`, `order_number`, `Messwert__mm_`, `orderNumber` und `a_____b` mit den Ausdrücken `"487"`, `"order number"`, `"Messwert [mm]"`, `"orderNumber"` und `"a"" + ""b"`. Eine Datei mit `a-b` und `a_b` ist `verified`; ihr Export wird als Ganzes abgelehnt. Die bestehende Gegenprobe mit einer signierten URL als Spaltenname bleibt `blocked`. Leser vor dieser Version lehnen solche Befunde ab.

## G · Dateigruppen

**G1 · Familie statt Einzeldateien.** Dateien unter einer reinen Parquet-Gruppe, die zu einer Namensfamilie mit mindestens zwei Dateien gehören, werden nicht mehr als eigene `file`-Kandidaten geführt; die Gruppe bleibt der Kandidat. Dateien ohne Familie bleiben einzelne `file`-Kandidaten und einzeln prüfbar. Ein Familienmitglied ist nie einzeln prüfbar. Mit einem neuen Inventar ist sein Pfad kein Kandidat: Exit 2 beziehungsweise `ValueError` vor jedem Zugriff. Mit einem Inventar von 0.3.1, das den Pfad noch als `file`-Kandidaten führt, ist das Ergebnis ein `blocked`-Einzeldateibefund (Grund: Mitglied einer Familie) ohne jeden Footerzugriff.

**G2 · Basisname.** Der Basisname einer Datei ist ihr Name ohne Endung, nachdem zuerst jede UUID in der Form 8-4-4-4-12 Hexadezimalziffern in beliebiger Schreibweise durch `<uuid>` und dann jede Ziffernfolge `[0-9]+` durch `#` ersetzt wurde. Groß- und Kleinschreibung bleibt erhalten. Dateien mit gleichem Basisnamen bilden eine Namensfamilie. Der Kandidat führt im `evidence` bis zu zehn Familien, absteigend nach Zahl, dann aufsteigend nach Basisname, mit Zahl und dem ersten Beispiel in Pfadreihenfolge; den Rest als Zahl der weiteren Familien und ihrer Dateien. Der Basisname ist ein Hinweis aus dem Listing und genügt allein nie für eine Bindung.

**G3 · Auswahl.** `inspect ROOT INVENTORY --path raw/ --name results --as parquet-group [--files GLOB]`: ohne `--files` die ganze Gruppe, mit `--files` die Dateien, deren Name dem Groß- und Kleinschreibung beachtenden Glob entspricht (wie `find --name`, auf den Dateinamen ohne Pfad). Nach dem Filter müssen mindestens zwei Dateien bleiben; null oder einer Treffer ergibt `blocked` (Grund: Auswahl ist keine Gruppe) ohne Footerzugriff. Die Gruppe muss weiterhin rein sein. Ein Ordner nur mit Dateien bleibt `file-group`-Kandidat, auch mit `_SUCCESS` oder PyDala-Sidecars; `format: parquet` trägt er nur, wenn mindestens zwei Dateien dazugehören und alle Parquet sind. Seine Auswahl mit `--as parquet-group` ist mit einem neuen Inventar eine ungültige Eingabe (Exit 2) vor jedem Zugriff; mit einem alten Inventar ohne das Merkmal ist das Ergebnis nach dem erneuten Listing `blocked` (Fremdeintrag). Ein Inventar gilt als alt, wenn eine Gruppe ohne Merkmal durch ihre eigenen Einzeldateien rein aussieht (mindestens zwei, alle Parquet, Zahl gleich `children`). Ein altes Inventar, das nur Ordner mit Fremdeintrag enthält, ist von einem neuen nicht unterscheidbar; seine Auswahl ist dann die ungültige Eingabe mit Exit 2 (Owner-Entscheid vom 22.12.2026). `--as pydala` bleibt für solche Ordner wie heute zulässig. Python: `inspect(root, inventory, path=…, name=…, as_format="parquet-group", files=None, sample=None)`. Ein leerer Glob, `sample` außerhalb 2 bis 1000, `--files` oder `--sample` ohne `--as parquet-group` sind ungültige Eingaben (Exit 2, `ValueError`) vor jedem Speicherzugriff.

**G4 · Bindung nur bei kompatiblem Schema.** Eine Dateigruppe ist ein Datensatz nur, wenn die gelesenen Footer kompatibel sind, bei jeder Auswahl nach G3, auch bei verschiedenen Basisnamen. Gelesen wird ohne `--sample` jede Datei der Auswahl; mit `--sample N` und `N` kleiner als die Zahl `M` der ausgewählten Dateien die `N` Dateien an den Indizes `floor(i·(M−1)/(N−1))` für `i` von 0 bis `N−1` der nach Pfad sortierten Auswahl (erste und letzte eingeschlossen); `N` ab `M` liest alle. Kompatibel heißt:

- Die gelesenen Dateien haben mindestens eine gemeinsame Spalte; vollständig disjunkte Schemata blockieren (Grund: keine gemeinsame Spalte).
- Eine Spalte, die in mehreren gelesenen Dateien vorkommt, hat überall denselben Parquet-Typ (physisch und logisch), sonst `blocked` mit `schema conflict`. Eine Typweitung (INT32 gegen INT64) ist nicht enthalten.
- Fehlt eine Spalte in mindestens einer gelesenen Datei, gehört sie zum vereinigten Schema und ist `nullable: true`. Sonst gilt ihre Nullbarkeit, wenn sie in allen gelesenen Dateien gleich ist, sonst `true`.
- Die Reihenfolge ist die des ersten gelesenen Footers, danach neue Spalten in der Reihenfolge ihres ersten Auftretens.

Die Stichprobe beschreibt nur die gelesenen Dateien. Sie sagt nichts über die übrigen und ersetzt keine Familienabdeckung.

**G5 · Ergebnisse.** Vier Status für `kind: parquet-group`, `version: 2`:

| Status | Wann | `reason` | `binding` | `files` | `fields` | `sample` | Exit |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `verified` | alle `M` gelesen, kompatibel | null | Bindung der Auswahl | alle `M` Pfade | Vereinigungsschema | null | 0 |
| `sampled` | `N < M` gelesen, kompatibel | `sample: N of M files read` | null | die `N` gelesenen Pfade | beobachtetes Vereinigungsschema | `{read: N, of: M}` | 3 |
| `blocked` | Konflikt in oder zwischen gelesenen Dateien, Auswahl keine Gruppe, Fremdeintrag | Kategorie | null | leer | leer | null | 3 |
| `incomplete` | Budget, Zeit oder Zugriff vor Abschluss, auch während der Stichprobe | Kategorie | null | leer | leer | null | 3 |

Jede Spalte eines `verified`- oder `sampled`-Befunds trägt `missing_in`, die Zahl der gelesenen Dateien ohne diese Spalte. Die Offline-Validierung und der Export lehnen ab: `missing_in` nicht kleiner als die Zahl der gelesenen Dateien, `missing_in` größer null bei `nullable: false`, und `sampled` jeglicher Art. Befunde von 0.3.x ohne `sample` und `missing_in` bleiben gültig: fehlende Schlüssel bedeuten alle Dateien gelesen und keine fehlende Spalte. T5 aus 0003 gilt für `sampled` nicht: Listen sind gefüllt, die Bindung bleibt null. Der Export bleibt auf `verified` beschränkt.

Es bleiben drei Bereiche je gelesener Datei; `--max-calls` und `--deadline` gelten weiter, ohne automatische Erhöhung.

**G6 · Darstellung und Suche.** `format: parquet` am `file-group`-Kandidaten ist eine neue, ausdrücklich zulässige Kombination (bisher für Präfixkandidaten verboten): gesetzt, wenn mindestens zwei direkte Dateien dazugehören und alle Parquet sind. `find --format parquet` erkennt die Gruppe über dieses Merkmal, nicht mehr über ihre Einzeldateien. Alte Inventare ohne das Merkmal bleiben lesbar; dort erkennt `find` reine Gruppen wie bisher über ihre Einzeldateien. Tabelle und Suchdokument zeigen die Gruppe als eine Zeile mit Zahl der Dateien und den Familien; `--name` trifft weiterhin nur den Kandidatenpfad, nicht die Familien.

## Ablauf im echten See

Vorschau, dann bewusst budgetierte volle Prüfung, dann Export: `--files 'mms2_results_2*' --sample 20` zeigt das Schema in einem Bruchteil der Anfragen; dieselbe Auswahl ohne `--sample` mit `--max-calls` oberhalb von dreimal Dateizahl plus Listing bindet alle Dateien und wird exportierbar. Für 13.185 Dateien sind das 39.555 Bereichslesungen, für die drei Familien 33.990, 5.274 und 291, jeweils zusätzlich zu den Listings; `--sample 1000` braucht 3.000. Das Standardbudget von 1.000 Aufrufen reicht für die beiden großen Familien nicht. Keine Zusage von HTTP-Kosten oder Laufzeit (ADR 0001).

## Abnahme

Synthetischer See. `raw/` (rein) mit `mms2_results_<ts>.parquet` ×3 (A: `orderNumber` INT64 ohne Annotation, `value` DOUBLE, `487` DOUBLE; in einer Datei fehlt `note` STRING), `mms2_results_mnl_<ts>.parquet` ×2 (B: `orderNumber` BYTE_ARRAY STRING, `station` STRING), `mms2_result_mnl_<ts>.parquet` ×2 (C: wie A ohne `487`), `metrics_<ts>.parquet` ×2 (D: eine Datei nur `duration` DOUBLE, die andere nur `count` INT64) und `notes.parquet` ×1 (nur `text` STRING). `misc/` (rein) mit `a.parquet`, `b.parquet`, `c.parquet` und identischem Schema. `spark/` mit zwei Parquet-Dateien und `_SUCCESS`.

1. `scan`: `raw/` ist `file-group` mit `format: parquet` und vier Familien (3, 2, 2, 2); `notes.parquet` ist `file`-Kandidat, die Familienmitglieder nicht. `find --format parquet` als Tabelle und als Suchdokument zeigt `raw/` als eine Zeile; `--name raw` trifft, `--name 'mms2_results_*'` nicht.
2. `--files 'mms2_results_*'` (A und B): `blocked`, `schema conflict` an `orderNumber` (INT64 gegen STRING). `raw/` ohne `--files`: `blocked`, keine gemeinsame Spalte über alle Dateien.
3. `--files 'mms2_results_mnl_*'`: `verified`, 2 Dateien, `orderNumber` String und `station` String.
4. `--files 'mms2_results_2*'` (genau A): `verified`, 3 Dateien, `note` mit `nullable: true` und `missing_in: 1`, `487` vorhanden.
5. Dieselbe Auswahl mit `--sample 2`: `sampled`, gelesen sind die erste und letzte Datei, `sample: {read: 2, of: 3}`, Export mit Exit 2 abgelehnt. Mit `--sample 5`: `verified`.
6. `--files 'metrics_*'`: `blocked`, keine gemeinsame Spalte. `misc/` ohne `--files`: `verified`, 3 Dateien.
7. `--files 'notes.parquet'` (ein Treffer): `blocked`, kein Footerzugriff. `--path raw/notes.parquet --name notes`: `verified`. `--path raw/<Mitglied von A>`: mit neuem Inventar Exit 2 vor jedem Zugriff; mit einem Inventar von 0.3.1 `blocked`, kein Footerzugriff.
8. `--max-calls 5` auf A: `incomplete`, leere Listen; auch wenn der Stopp in die Stichprobe fällt.
9. Export aus Schritt 3, 4 und `misc/`: ein Modell mit `c487` und `"487"`. Datei mit `a-b` und `a_b`: Befund `verified`, Export als Ganzes abgelehnt. Datei mit `a" + "b`: Ausdruck `"a"" + ""b"`. Alter v2-Gruppenbefund ohne `sample`: Export geht; `missing_in: 2` bei zwei Dateien oder `missing_in: 1` mit `nullable: false`: abgelehnt.
10. `spark/` ist `file-group` ohne `format: parquet`; `--as parquet-group` darauf: mit neuem Inventar Exit 2 vor jedem Zugriff, mit einem Inventar von 0.3.1 `blocked` (Fremdeintrag). `--sample 1` und `--files ''`: Exit 2 beziehungsweise `ValueError`.
11. Hive und flaches PyDala wie zuvor: eine flache PyDala-Gruppe mit abweichenden Schemata bleibt `blocked`.
12. Python `inspect(…, as_format="parquet-group", files="mms2_results_2*", sample=2)` liefert dasselbe Dokument wie die CLI.

## Nicht-Ziele

Typweitung, Unterordner innerhalb einer Gruppe, Gruppen mit Fremddateien, Stichproben, Auswahlfilter oder vereinigte Schemata für Hive, PyDala oder Tabellen, Änderungen an Partitionsschlüsseln oder Tabellen-Schemata (dort gilt nur N), eine Erweiterung von `--name` auf Familien.

## Festlegungen (mit der Spezifikation freigegeben)

1. Vollständig disjunkte Schemata gelten nicht als kompatibel (G4).
2. `sampled` beendet mit Exit 3 wie jeder nicht verifizierte Befund (G5).
3. `find --name` trifft weiterhin nur den Kandidatenpfad (G6).
