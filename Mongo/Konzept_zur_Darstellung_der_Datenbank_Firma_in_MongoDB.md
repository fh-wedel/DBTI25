# Konzept: Darstellung der Datenbank "Firma" in MongoDB

Ausgearbeitet von: Tim-Alexander Smentek (106055), Simon Keitel (106052) und Jakob Podszus (105452)

#### Muss die Datenbank in Normalform stehen?
Im Gegensatz zum relationalen Ansatz ist das Ziel in MongoDB eine gezielte **Denormalisierung**. Daten, die logisch zusammengehören und häufig gemeinsam abgefragt werden, werden in einem einzigen Dokument zusammengefasst. Dies optimiert die Lese-Performance, da komplexe `JOIN`-Operationen entfallen. Also muss die Datenbank nicht in Normalform stehen.

#### Müssen alle Zusammenhänge über Fremdschlüssel repräsentiert werden?
Beziehungen können auf zwei Arten modelliert werden:

**Embedding:** Daten aus einer "To-Many"-Beziehung oder "To-One"-Beziehung werden direkt als Sub-Dokumente oder Arrays in das Hauptdokument integriert. Diese Art der Speicherung ist vor allem sinnvoll, wenn die im Array gespeicherten Daten zum Hauptobjekt gehören, wie z.B. verschiedene Ausleihen einem Leser zuzuordnen sind.
**Referencing:** Ähnlich wie bei Fremdschlüsseln wird nur eine ID des referenzierten Dokuments gespeichert. Dies wird verwendet, wenn die referenzierten Dokumente sehr groß sind, sich häufig unabhängig voneinander ändern oder von vielen anderen Dokumenten referenziert werden.

Es existiert also neben der Methode der Referenz, wie bei Fremdschlüsseln, auch noch eine andere Methode und es müssen nicht alle Zusammenhänge
darüber repräsentiert werden sondern es sollte situationsabängig entschieden werden.

### Collection `personal`

Die Collection `personal` fasst die Informationen aus den relationalen Tabellen `personal`, `abteilung`, `gehalt`, `kind` und `praemie` zusammen. Ein einzelnes Dokument repräsentiert einen Mitarbeiter mit all seinen zugehörigen Daten.
Ein Mitarbeiter wird fast immer im Kontext seiner Abteilung, seines Gehalts und seiner Kinder abgefragt, wie im Part zu Beziehungen über Embedding erwähnt. Die Zusammenführung in einem Dokument macht Abfragen schnell und intuitiv.

* **Beispiel:**
  ```json
  {
    "_id": 123,
    "name": "Lehmann",
    "vorname": "Karl",
    "krankenkasse": "aok",
    "abteilung": {
      "abt_nr": "d13",
      "name": "Produktion"
    },
    "gehalt": {
      "geh_stufe": "it3",
      "betrag": 3027
    },
    "kinder": [
      { "k_name": "Lehmann",
        "k_vorname": "Sven",
        "k_geb": 2002 },
      { "k_name": "Lehmann",
        "k_vorname": "Karl",
        "k_geb": 2004 }
    ],
    "praemien": []
  }
  ```

### Collection `maschinen`

Maschinen sind eigenständige Entitäten mit eigener Identität und erhalten daher eine eigene Collection. Außerdem kann eine Maschine unabhängig von Mitarbeitern existieren oder abgefragt werden und wird daher auch nicht embedded in diesen gespeichert. Die Beziehung zum verantwortlichen Mitarbeiter wird über eine Referenz auf dessen Personalnummer (`_id` in der `personal`-Collection) hergestellt, da auch der jeweilige Mitarbeiter unabhängig von der Maschine ist und für mehrere Maschinen verantwortlich sein kann. Daher sollte dieser nicht in der Maschine gespeichert werden.
Durch diese Strukturierung wird eine klare Trennung der Entitäten gewährleistet und beide Entitäten wie deren Zusammenhang bleibt einfach abzufragen.


*   **Beispiel:**
    ```json
    {
      "_id": 1,
      "name": "Bohrmaschine",
      "verantwortlicher_pnr": 123,
      "ansch_datum": {
        "$date": "1999-02-01T00:00:00Z"
      },
      "neuwert": 30000,
      "zeitwert": 15000
    }
    ```

### Collection `abteilung` und `gehalt`

Die Collections `abteilung` und `gehalt` werden auch weiterhin in der MongoDB-Datenbank verwaltet, obwohl alle relevanten Informationen in der `personal`-Collection gespeichert werden und Operationen dadurch zum Teil komplexer werden.
Dies steht zwar im Widerspruch zum Prinzip der Denormalisierung, wird aber in Kauf genommen, um die Collections weiterhin als Verwaltungs-Werkzeug oder Lookup-Collections zur Verfügung stehen zu haben.
Dies bietet den Vorteil, dass beim Anlegen neuer Dokumente in der `personal`-Collection auf diese zentrale, konsistente Liste zur Auswahl der jeweiligen Abteilung oder Gehaltsstufe zugegriffen werden kann. Dadurch lässt sich die `gehalt`-Collection einfach ausgeben, ohne alle Mitarbeiter durchlaufen zu müssen. Außerdem wird mit dieser zentralen Liste zur Verhinderung von falschen Werten in den Einbettungen beigetragen.

*   **Beispiel:**
    ```json
    {
    "_id": "it1",
    "betrag": 2523
    }

    {
    "_id": "d11",
    "name": "Verwaltung"
    }
    ```