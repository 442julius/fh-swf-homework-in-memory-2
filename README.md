### **Hausarbeit: Angewandtes In-Memory Computing**

Dieses Repository enthält die Materialien für die Hausarbeit zum Kurs "Angewandtes In-Memory Computing" an der Fachhochschule Südwestfalen.

##### Übersicht

Die Hausarbeit befasst sich mit der Analyse und Verarbeitung von Prozessdaten einer induktiven Vergütung von Draht mit inkonstantem Durchmesser. Ziel ist es mit dem Einsatz von In-Memory Technologien eine Inline-Prozesskontrolle zu implementieren.

##### Anweisungen

Alle detaillierten Aufgabenstellungen, Lernziele und Abgabemodalitäten finden Sie in der Datei `HAUSARBEIT.md`.
Bitte beachten Sie, dass Sie für diese Aufgabe den Datenstrom selbst simulieren müssen.

##### Repository-Struktur

- `HAUSARBEIT.md`: Das Hauptdokument mit allen Anweisungen zur Hausarbeit.
- `code_snippets/`: Enthält Hilfsskripte, insbesondere `kafka_producer.py` zur Simulation des Datenstroms.
- `data/`: Beinhaltet den komprimierten Datensatz `process_data.json.gz` (24h Simulation).
- `loesung_template/`: Vorlagen für die Abgabe Ihrer Lösungen.

##### Daten entpacken

Da der Datensatz sehr groß ist, wurde er mit Gzip komprimiert. Vor der Verwendung mit dem `kafka_producer.py` muss die Datei entpackt werden:

- **Linux / macOS:**
  Öffnen Sie ein Terminal im Verzeichnis `data/` und führen Sie aus:
  ```bash
  gunzip process_data.json.gz
  ```

- **Windows:**
  - **PowerShell / Eingabeaufforderung:**
    ```powershell
    tar -xvzf process_data.json.gz
    ```
  - **GUI:** Verwenden Sie ein Tool wie 7-Zip oder WinRAR (Rechtsklick -> "Hier entpacken").
