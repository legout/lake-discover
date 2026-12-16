# Eigenständiges Werkzeug mit obstore als Speicherzugang

Entschieden für lake-discover im Handoff (lokal): CLI und Python-API bleiben unabhängig von featherBI, fsspeckit und Ariadne. Ein gemeinsamer asynchroner Speicherzugang über obstore hält den Scan ohne DataFrame-Stack nutzbar; deshalb bauen wir die öffentliche Schnittstelle weder auf fsspec-Dateisystemen noch auf S3-spezifischen Paginatoren auf.

Wir akzeptieren dafür eine sichtbare Grenze: Ein Delimiter-Aufruf kann intern mehrere Seiten und Wiederholungen umfassen und alle direkten Kinder materialisieren. Wir begrenzen logische Arbeit und Wartezeit, versprechen aber weder exakte HTTP-Kosten noch einen festen RAM-Verbrauch. Ein S3-Paginator würde die Seitensteuerung erleichtern, bräuchte für ein hartes Request-Limit aber auch Kontrolle über Wiederholungen. Die Entscheidung beruht auf diesem Vertrag, nicht auf einer allgemeinen Geschwindigkeitsrangfolge aus dem lokalen Vergleich (lokal).
