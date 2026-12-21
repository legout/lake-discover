# 0003 · Dataset-Grenzen und Tabellenstände

Planrevision 1 zu [0003 Rev. 1](../specs/2026-12-16-0003-dataset-formats.md), Owner-Freigabe „Beide freigeben“ vom 16.12.2026. Start nach [M9](../plans/2026-12-16-0002-access-find.md), zunächst lokal und S3. Reihenfolge M10 → M11 → M12 → M13.

## M10 · Parquet-Gruppen und PyDala2-Layout (G1, G2, T5, T6)

Die zwei Finanzdateien aus 0001 zuerst ohne und mit expliziter Gruppenauswahl testen. Listing und Hive-Prüfung um die drei benannten Sidecars ergänzen. Mit künstlichen, nicht deserialisierbaren Sidecars per Zugriffsmitschnitt null Sidecar-GETs zeigen. Normale Hive-Auswahl darf keine Fremddatei still übergehen. Den v2-Befund samt striktem Offline-Leser und v1-Kompatibilität hier erstmals liefern. CLI und Python müssen dieselbe Menge binden.

## M11 · Delta (T1, T2, T5, T6)

Zuerst prüfen, ob der gewählte Decoder ausschließlich vom budgetierten Speicherzugang gelieferte Log- und Checkpointdaten verarbeiten kann. Dann Stand und Schema rekonstruieren, erst danach Bindung erzeugen. Das Add/Remove-Beispiel aus T2 mit und ohne Checkpoint gegen einen unabhängigen Delta-Leser prüfen. Negative Kontrollen: Loglücke, externe Referenz, nicht unterstütztes Feature und Budgetende. Keine ältere Ersatzversion.

## M12 · Iceberg (T1, T3, T5, T6)

Bestätigten relativen Zeiger prüfen, JSON und Avro-Manifeste mit denselben Grenzen lesen. Dateimenge und Schema gegen einen unabhängig erzeugten Snapshot mit gelöschter und verwaister Datei prüfen. Ein größerer Dateiname darf die Wahl nicht ändern. Gewechselter Zeiger, externer Manifestpfad und nicht unterstützte Deletes verhindern eine Bindung.

## M13 · DuckLake (T1, T4–T6)

Zuerst mit isolierter synthetischer DuckDB-Katalogkopie belegen, dass lesender Zugriff ohne Extension-Download, externe SQL-Zugriffe oder neue Dateien möglich ist. Danach explizite Katalogsuche und Auswahl in einer konsistenten Sicht anbinden. T4-Beispiel mit zwei Schemas und abgelaufener Datei über CLI und API prüfen. Verzeichnisinhalt und Kataloghash vor und nach dem Lauf vergleichen.

## Abnahme innerhalb jedes Schritts

Kleine synthetische Dateien mit verschiedenen Summen für aktuelle und entfernte Daten verwenden. Referenzleser und erwartete Summe unabhängig festlegen. Export offline mit dem festgehaltenen Stand prüfen; kein loses Parquet-Glob. Fehlende Bindungsfähigkeit blockiert den jeweiligen Export. Abhängigkeiten erst nach Lizenz-, Isolation- und Budgetnachweis optional aufnehmen. Bei fehlender Machbarkeit zur Spezifikation zurückkehren.

Ein Verantwortlicher je Schritt inklusive CLI, API, Dokumentation und Tests. Erst nach Nachweis weiter. Nur synthetische Fixtures; keine Live-Freigabe. [Begriffe](../../CONTEXT.md) und [ADR 0001](../adr/0001-standalone-obstore.md) gelten; keine neue verbindliche SDK-Wahl. Planning Contract v1, Katalogrevision unbekannt. Planentwurf, keine Ausführungsfreigabe.
