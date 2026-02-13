# Hausarbeit: Inline Prozesskontrolle einer induktiven Vergütung von Draht mit inkonstantem Durchmesser

## 1\. Einleitung & Szenario

Im Rahmen dieser Hausarbeit analysieren Sie Prozessdaten einer **induktiven Drahtvergütung** mit variierendem Drahtdurchmesser. Die Daten werden kontinuierlich mit einer Frequenz von **10 Hz** erfasst und über Apache Kafka im Topic `1031103_1000` bereitgestellt.

Der Datenstrom umfasst unter anderem Informationen zu:

* Härtetemperatur  
* Anlasstemperatur  
* Drahtdurchmesser  
* Drahtgeschwindigkeit  
* Drahtlänge

### Architekturkontext & Simulation

Die Prozessdaten werden in der Realität durch einen Datencollector direkt aus der Anlagensteuerung gelesen.

**Für diese Hausarbeit simulieren wir diesen Datenstrom:** Wir stellen Ihnen einen Datensatz (`data/process_data.json`) zur Verfügung, der 24 Stunden einer realitätsnahen Produktion abbildet. Nutzen Sie das bereitgestellte Skript `code_snippets/kafka_producer.py`, um diese Daten in Ihr lokales Kafka-System einzuspielen. Dies ermöglicht Ihnen, Ihre Lösung jederzeit deterministisch zu testen.

Ziel ist die Entwicklung einer **ereignisgetriebenen Streaming-Architektur**, die es erlaubt, Prozesszustände während der laufenden Produktion zu analysieren. Batch-orientierte oder nachgelagerte Offline-Auswertungen sind ausdrücklich nicht Teil der Aufgabenstellung.

### Problemstellung

In der aktuellen Systemlandschaft erfolgt die Analyse der Prozessdaten ausschließlich **nachträglich**. Zwar können Qualitätsmerkmale wie Drahtprofile oder Temperaturverläufe im Nachhinein bewertet werden, ein **direktes Eingreifen in den laufenden Prozess** ist jedoch nicht möglich.

Durch den Einsatz von **In-Memory- und Streaming-Technologien** soll eine Inline-Prozessanalyse realisiert werden, die dem Anlagenbediener während der Produktion relevante Informationen, Warnungen und Qualitätsindikatoren zur Verfügung stellt.

### Aufgabenübersicht

Ihre Aufgabe ist es, eine Inline-Prozessanalyse zu entwerfen und umzusetzen, die aus den folgenden Modulen besteht:

* **Korrelationsanalyse:** Untersuchung der Abhängigkeiten zwischen Geschwindigkeit und Temperatur  
* **Schwellwerterkennung:** Ereignisgetriebene Alarmierung bei Prozessabweichungen ohne Batch-Verzögerung  
* **Profilerkennung:** Identifikation und Bewertung von Drahtprofilen mit variierendem Durchmesser

---

## 2\. Lernziele

Nach erfolgreicher Bearbeitung dieser Hausarbeit sind Sie in der Lage:

* eine bestehende industrielle Streaming-Architektur zu analysieren und zu erweitern,  
* kontinuierliche Prozessdaten ereignisgetrieben zu verarbeiten,  
* geeignete Windowing- und State-Konzepte für Streaming-Anwendungen zu wählen,  
* statistische Methoden (z. B. Korrelation, Six-Sigma) im Streaming-Kontext anzuwenden,  
* Qualitätsabweichungen in Echtzeit zu erkennen und als Events zu modellieren,  
* komplexe Muster (Profile) aus zeitlich geordneten Messdaten abzuleiten,  
* Streaming-Analyse und Visualisierung architektonisch sauber zu entkoppeln,  
* die Grenzen und Herausforderungen verteilter, zustandsbehafteter Systeme kritisch zu reflektieren.

---

## Teil 1: Korrelationsanalyse – Abhängigkeit zwischen Geschwindigkeit und Temperatur

Ein kontinuierlicher Datenstrom enthält Messwerte zur Geschwindigkeit und Temperatur eines Systems. Die Daten werden über Apache Kafka bereitgestellt und enthalten mindestens die Felder `timestamp`, `speed` (`fGeschwindigkeit1`) und `temperature` (`fHaertetemperatur`).

### Aufgabe

* Implementieren Sie eine Kafka-Streams-Anwendung (oder vergleichbar in Python) zur Verarbeitung des Datenstroms.  
* Analysieren Sie die Abhängigkeit zwischen Geschwindigkeit und Temperatur mittels einer Korrelationsanalyse.  
* Verwenden Sie ein **geeignetes Korrelationsmaß** und begründen Sie Ihre Auswahl.  
* Die Korrelation ist in **geeigneten Zeitfenstern** zu berechnen.  
* Begründen Sie Ihre Wahl des Windowing-Konzepts.  
* Geben Sie die berechneten Korrelationswerte in einem separaten Kafka Topic aus.

Ziel ist es, den Zusammenhang zwischen Geschwindigkeit und Temperatur unter Streaming-Bedingungen quantitativ zu bewerten.

---

## Teil 2: Implementierung von Schwellwerterkennung – Ereignisgetriebene Alarmierung

Während der laufenden Produktion sind die Prozesswerte **Härtetemperatur** und **Anlasstemperatur** kontinuierlich und **separat** zu überwachen.

### Aufgabe

* Berechnen Sie dynamisch während der Produktion Eingriffsgrenzen für beide Prozesswerte.  
* Nutzen Sie hierfür die **Standardmethodik nach Six Sigma** (Mittelwert ± 3 Standardabweichungen).  
* Die Eingriffsgrenzen sind auf Basis eines **gleitenden Zeitfensters** zu berechnen.  
* Wird eine Eingriffsgrenze verletzt, ist **ereignisgetrieben und ohne Batch-Verzögerung** eine Alarmnachricht zu erzeugen.  
* Die Alarmnachricht ist in das Kafka Topic `1031103_801` zu senden.

Die Alarmnachricht muss mindestens folgende Informationen enthalten:

* Zeitstempel  
* betroffener Prozesswert  
* aktueller Messwert

Ziel der Alarmierung ist es, den Anlagenbediener darauf hinzuweisen, dass der Prozess die zulässigen Eingriffsgrenzen verlässt.

---

## Teil 3: Profilerkennung und Visualisierung

Entwickeln Sie ein Modul zur **Erkennung von Drahtprofilen** auf Basis des kontinuierlichen Kafka-Datenstroms.

Ein Profil besteht aus folgenden vier Abschnitten (siehe simulierte Daten):

1. **Konstanter Bereich mit kleinem Durchmesser** (L2 / Space)  
2. **Ansteigender Übergangsbereich** (L3 / Rise)  
3. **Konstanter Bereich mit größerem Durchmesser** (L1 / Plateau)  
4. **Abfallender Übergangsbereich** (L4 / Fall)

Die Profile sind unter Verwendung der Variablen **„Drahtlänge 1“** (in mm) und **„Durchmesser 1“** zu erkennen.

### Aufgaben: Profilerkennung

* Erkennen Sie alle Profile im Datensatz.  
* Bestimmen Sie für jedes erkannte Profil die Längen **L1 bis L4**.  
* Berechnen Sie für jede Länge (L1–L4) den **Mittelwert über alle erkannten Profile**.  
* Ein Profil gilt als **nicht in Ordnung (n.i.O.)**, wenn mindestens eine der Längen um mehr als **±30 mm** vom erwarteten Mittelwert abweicht.  
* Abweichende Profile sind als Ereignis in ein **separates Kafka Topic** zu senden.

Die konkrete Methodik zur Erkennung der Profilsegmente ist zu dokumentieren und zu begründen.

### Aufgaben: Visualisierung

* Entwickeln Sie ein separates Modul zur Visualisierung, das **ebenfalls direkt auf dem Kafka Stream arbeitet**.  
* Visualisieren Sie:  
  * Durchmesser  
  * Härtetemperatur  
  * Anlasstemperatur jeweils über der Drahtlänge in einem Diagramm.  
* Stellen Sie zusätzlich dar:  
  * die **Gesamtzahl der erkannten Profile**  
  * die **Anzahl der Profile, die nicht in Ordnung sind**

### Architekturvorgabe

* Profilerkennung und Visualisierung sind **entkoppelt zu implementieren**.  
* Beide Module konsumieren die Daten ausschließlich aus Kafka.  
* Eine direkte Kopplung der Module ist nicht zulässig.

---

## 4\. Abgabe

Die Abgabe erfolgt in digitaler Form und umfasst die folgenden Bestandteile:

* **Dokumentation** (`loesung_template/analyse.md`):   
   Schriftliche Ausarbeitung, in der  
    
  * Ihre Vorgehensweise,  
  * die gewählte Architektur,  
  * die verwendeten Methoden und Annahmen (z.B. Windowing-Größen),  
  * sowie zentrale Designentscheidungen nachvollziehbar erläutert werden.


* **Skripte / Quellcode: Vollständige** und lauffähige Implementierung aller Module (z. B. Kafka Producer, Consumer, Visualisierung). Der Code ist so zu strukturieren, dass die einzelnen Aufgabenteile klar voneinander getrennt sind.  
    
* **Präsentationsvideo (ca. 5 Minuten):** Kurzes Video, in dem die entwickelte Lösung vorgestellt wird. Das Video sollte  
    
  * die Gesamtarchitektur erläutern,  
  * die Funktionsweise der einzelnen Aufgabenteile erklären,  
  * sowie exemplarisch die Ergebnisse (z. B. Alarme, erkannte Profile, Visualisierung) zeigen.

Alle Abgabebestandteile müssen eindeutig einer Person zuordenbar sein.

---

**Hinweis:** Alle Lösungen sind so zu gestalten, dass sie unter kontinuierlichen Streaming-Bedingungen funktionieren.
