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

**Basisname**: Der Name einer Datei ohne Endung, in dem jede UUID durch `<uuid>` und jede weitere Ziffernfolge durch `#` ersetzt ist; die Schreibweise bleibt erhalten. Er wird aus dem Listing gebildet und sagt nichts über den Inhalt.
_Vermeiden_: Dateimuster, Schema

**Namensfamilie**: Mindestens zwei Dateien eines Ordners mit gleichem Basisnamen. Sie ist ein Hinweis aus dem Listing, nie eine Auswahl und nie eine Bindung; ein Mitglied ist einzeln nicht auswählbar, und die Dateigruppe bleibt der Kandidat.
_Vermeiden_: Datensatz, Tabelle

**Stichprobe**: Die Prüfung von nur `N` der ausgewählten Dateien einer Dateigruppe, verteilt über die nach Pfad sortierte Auswahl. Sie beschreibt nur die gelesenen Dateien, sagt nichts über die übrigen, ersetzt keine Familienabdeckung und bindet nichts.
_Vermeiden_: Teilbindung, Vorabprüfung als Nachweis
