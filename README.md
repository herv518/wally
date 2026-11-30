# WALLY

WALLY ist jetzt in zwei klar getrennte Teile aufgeteilt:

- `frontend/`: schlankes Voice-Widget mit nur dem WALLY-Kopf (`frontend/widget.html`)
- `backend/`: Node.js API/Proxy fuer xAI Realtime Voice (`backend/server.js`)

Der bestehende Python-Agent bleibt unveraendert in `wally/`.

## Struktur

- `frontend/widget.html` -> Widget-UI (WALLY-Kopf, Start/Stop, API-Key)
- `backend/server.js` -> statische Auslieferung des Frontends + `POST /api/xai/turn`
- `backend/package.json` -> Backend-Abhaengigkeiten (`ws`) und Startskript
- `server.js` -> Root-Entry, delegiert an `backend/server.js`
- `wally/` -> CLI-Agent mit Markdown-Steuerung und lokalen Tools

## Quickstart Widget + Backend

```bash
cd ~/Desktop/WALLY
cd backend
npm install
XAI_API_KEY=dein_key npm start
```

Alternativ per Datei:

```bash
cd ~/Desktop/WALLY/backend
printf "XAI_API_KEY=dein_key\n" > .env
npm start
```

Dann im Browser:

```text
http://localhost:8080
```

## API

### Fahrzeugauskunft auf Key2Drive

Die öffentlich bedienbaren Faktenfragen verwenden `GET /api/inventory?source=key2drive`.
Dieser Abruf liefert Zeitstempel und Anzahl des veröffentlichten Fahrzeugbestands.
Mit `id` kommen die geprüften Daten eines einzelnen Inserats hinzu. Die feste Ansicht
`ansicht=alternativen` liefert bis zu drei weitere Angebote. Wenn möglich stammen sie
von der Marke des angegebenen Fahrzeugs. Ein fehlendes Inserat ergibt HTTP 404,
eine fehlerhafte Quelle HTTP 503. Für diese Abrufe wird keine Sprachsitzung angelegt.

Der frühere Plaudermodus ist beendet. Alte Gesprächsstarts mit leerem Objekt oder
`mode: "entertainment"` erhalten HTTP 410. Der separate freie Sprachdialog zu
Fahrzeugen ist standardmäßig deaktiviert. Erst mit `ROLFI_INVENTORY_ENABLED=true`
kann ein berechtigter Website-Ursprung `POST /api/rolfi/start` mit
`{"mode":"inventory","currentVehicleId":"20044"}` aufrufen. Die Inseratsnummer ist
optional. Der Server bestätigt `mode: "inventory"` und `reports: false`. Dieser
Modus nutzt `/api/rolfi/live` und die Stimme Rex. `POST /api/rolfi/end` beendet die
Sitzung. Der ältere Endpunkt `/api/rolfi/finish` meldet weiter `sent: false`.

Für konkrete Angebote erhält das Sprachmodell ein rein lesendes Werkzeug. Der Server
holt den vollständigen öffentlichen `https://key2drive.de/api/catalog` mit einer festen
GET-Anfrage, die keine Nutzerworte, Inserats- oder Sitzungsnummer enthält.
Rolfi verwendet ausgewählte Inseratsdaten bis zu 60 Sekunden ab dem Zeitstempel des
öffentlichen Katalogs erneut. Bei der nächsten Fahrzeugfrage lädt er den Bestand neu,
auch im laufenden Gespräch. Neu veröffentlichte Inserate werden damit auffindbar,
zurückgezogene Inserate verschwinden aus der Auskunft. Der Server verwirft als veraltet, fehlerhaft oder unvollständig
gekennzeichnete Ergebnisse. Bei Fahrzeugfragen liefert das Werkzeug belegte Einzelangaben,
Trefferzahlen oder maximal vier Beispiele pro Abfrage. Je nach Modellanfrage berücksichtigt
es nur bestätigte Merkmale. Fehlt ein belegter Preis, verweist Rolfi auf das verlinkte Originalinserat.
Der eigene Bestandsdienst erstellt keine Gesprächsnotiz, versendet keine Nachricht und schreibt keine
Suchanfragen in seine Protokolle.

### Allgemeine Sprachroute

- `POST /api/xai/turn`
- Erwartet JSON mit `audioBase64` (webm), optional `apiKey`, `history`, `instructions`
- Antwort: `{ text, transcript, audioBase64 }`

## Python-CLI (optional, separater Teil)

Der lokale CLI-Agent liegt unter `wally/` und nutzt:

- Markdown-Konfig in `wally/md/`
- Tools in `wally/tools/`
- Indexing via `wally/scripts/index_project.py`

## Sicherheit

- Empfohlen: API-Key nur im Backend setzen (`XAI_API_KEY`), nicht im Frontend-Code.
- Optionaler Widget-Key bleibt nur in der Browser-Session (Override).
- Python-Agent bleibt standardmaessig read-only (`READ_ONLY=1`).
