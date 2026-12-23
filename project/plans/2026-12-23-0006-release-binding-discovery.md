# 0006 · Plan: 0.4.0, ausführbares Binding, DuckLake und DuckDB

Planrevision 1, angenommen am 23.12.2026 („ok. fix first und M24 umsetzen“). Zur Ausführung freigegeben: M24, M25 und (23.12.2026, „Vorher M28“) M28, danach M34. M28 wird vor M27 gezogen: Es hängt nicht von der Frage des SQL-Einschlusses in Ariadne ab. Grundlage: [0009 Revision 2](../specs/2026-12-23-0009-executable-source-binding.md) und [0010 Revision 2](../specs/2026-12-23-0010-ducklake-and-duckdb-discovery.md), beide angenommen. Der Plan erteilt darüber hinaus keine Ausführungs-, Push- oder Release-Freigabe.

Für jeden Schritt gilt: zuerst fehlschlagende Tests mit Erwartungen aus der Spec; volle Suite unter `tests/sandbox.sh` mit isoliertem HOME und `UV_OFFLINE=1`; keine echten Cloud-Zugriffe; ein Writer je Schritt; lokaler Commit.

## Abschnitt A · 0.4.0

| Schritt | Inhalt | Nachweis | Review |
|---|---|---|---|
| **M24** | 0010 D1 (DuckLake-Marker, Sperre in `inspect` vor allen Filtern, Exportsperre für Altbefunde) und D4 für den bestehenden Katalogleser | 0010 Abnahme 1, 2, 6; D4-Fälle mit generierter Spalte | unabhängig, mit Sicherheitsblick |
| **M25** | Unabhängiger Review von M21–M23 und `unknown="skip"`; Befunde beheben; `--unknown skip` in der CLI | Reviewer-Verdikt `pass`; CLI-Test | ist der Review |
| **M26** | CHANGELOG, Version 0.4.0, Doku; danach Push und Release **nur auf ausdrückliche Freigabe** | Suite, Build, Installation aus dem Wheel | – |

Vor M26: Live-Lauf des Eigentümers bis zum Ossie-Modell.

## Abschnitt B · Binding (0009, lake-discover 0.5.0 und Ariadne)

| Schritt | Ort | Inhalt | Nachweis |
|---|---|---|---|
| **M27** | Wegwerf-Probe | Offene Fragen aus 0009: Loopback-S3 mit HTTPS und eigener CA; exakte Freigaben gegen Glob; Secret-DDL vor Ausführung erkennbar. **Stopp-Gate:** Scheitert A3, zurück zum Eigentümer. | Probe-Notiz in `project/research` |
| **M28** | lake-discover | B1–B4: Auswahl im Befund, `--bind`, Ablehnungen | 0009 Abnahme 5, 6 |
| **M29** | Ariadne (eigene Spec dort, verweist auf 0009) | A1 lokal: Namen, `union_by_name`, keine Hive-Automatik | Abnahme 1 |
| **M30** | Ariadne | A2–A5: S3, Einschluss, `verify`/`add` | Abnahme 2–4, 7; unabhängiges Sicherheitsreview |

M28 und M29 sind nach M27 unabhängig; M30 braucht M29.

## Abschnitt C · DuckDB-Dateien und Objektspeicher (0010)

| Schritt | Inhalt | Nachweis |
|---|---|---|
| **M31** | D2 und D3 lokal | Abnahme 2, 3 |
| **M32** | D5: Laden aus dem Objektspeicher | Abnahme 4 |
| **M33** | D6: DuckLake mit Daten im Objektspeicher | Abnahme 5 |

Reihenfolge M31 → M32 → M33. Abschnitt C ist von B unabhängig, ändert aber dieselben Module (`inspection.py`, `inventory.py`); deshalb nicht parallel zu M28.

## Abschnitt D · Katalog-Export (0011)

| Schritt | Inhalt | Nachweis |
|---|---|---|
| **M34** | K1–K5; nutzt die von M28 festgehaltenen Typen leerer Dateien | 0011 Abnahme 1–5, unabhängiges Review |

Nach M28.

## Risiken

- A3 lässt sich mit DuckDB allein nicht erfüllen und braucht eine SQL-Prüfung in Ariadne (klärt M27).
- Die DuckLake-Erweiterung steht in der Testumgebung offline nicht bereit (dann Fixtures, offen ausgewiesen).
- Echte Cloudpfade, Firmen-CA und 13.000 Dateien bleiben bis zur Live-Abnahme unbelegt.

## Nicht im Plan

Postgres- und SQLite-Kataloge.
