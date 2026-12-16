# lake-discover

lake-discover trennt die beobachtete Struktur eines Data Lakes von der fachlichen Bedeutung der Daten.

## Begriffe

**Scan-Wurzel**: Das für einen Lauf gewählte Verzeichnis oder Objektpräfix. Eine gespeicherte Wurzel ist keine Zugriffsberechtigung.

**Kandidat**: Eine Datei oder ein Präfix mit Hinweisen aus einem Listing. Selbst ein plausibler Tabellenmarker ist kein Beweis für einen gültigen Tabellenstand.
_Vermeiden_: bestätigte Tabelle

**Inventar**: Der physische Befund unter einer Scan-Wurzel mit Pfaden, Hinweisen, Unsicherheiten und Angaben zur Abdeckung.
_Vermeiden_: Katalog, semantisches Modell

**Scan-Abdeckung**: Vollständigkeit des vereinbarten Suchlaufs, nicht Gültigkeit seiner Treffer. Ein vollständig gelisteter, beschädigter Delta-Kandidat kann blockiert bleiben.

**Auswahl**: Die ausdrückliche Zuordnung eines Kandidaten zu einem logischen Namen durch den Aufrufer. Gleiche Dateinamen oder Schemata sind keine Auswahl.

**Hive-Dataset**: Eine als Einheit ausgewählte Sammlung von Dateien mit Partitionen in Verzeichnissen der Form `schlüssel=wert`. Das Muster allein belegt keine Zusammengehörigkeit.

**Prüfbefund**: Das eigenständige Ergebnis einer Metadatenprüfung für genau eine Auswahl. Es beschreibt den beobachteten Zustand, nicht die Gültigkeit künftiger Dateiversionen.

**Physische Bindung**: Die Zuordnung eines logischen Namens zu einer Wurzel und einer bestimmten Datei oder Dateimenge. Sie ist vom logischen Quellnamen im Ossie-Modell getrennt.
