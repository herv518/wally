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

### Key2Drive-Browsergespräch mit Rolfi

Key2Drive startet die Sprachunterhaltung über `POST /api/rolfi/start`. Bei
`mode: "entertainment"` verbindet sich der Browser mit `/api/rolfi/live`.
`POST /api/rolfi/end` beendet die Sitzung. Der bisherige Endpunkt
`/api/rolfi/finish` beendet sie ebenfalls und antwortet mit `sent: false`.

Der Browser überträgt Sprache in einer laufenden xAI-Verbindung. Der Relay
erstellt weder eine Gesprächsnotiz noch versendet er Gesprächsinhalte an das
Autohaus. Für diesen Modus braucht der Dienst `XAI_API_KEY` sowie die
Key2Drive-Adresse in `ALLOWED_ORIGINS`.

### Vorbereitete Bestandsauskunft

Der Bestandsmodus ist standardmäßig ausgeschaltet. Mit `ROLFI_INVENTORY_ENABLED=true`
kann ein berechtigter Website-Ursprung `POST /api/rolfi/start` mit
`{"mode":"inventory","currentVehicleId":"20044"}` aufrufen. Die Inseratsnummer ist optional.
Der Server bestätigt den Modus mit `mode: "inventory"` und `reports: false`.
Audio läuft über dieselbe unterbrechbare Live-Verbindung mit der Stimme Rex.
Bisherige Aufrufe mit leerem Startobjekt behalten den Unterhaltungsmodus.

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

Der öffentliche Abruf `GET /api/inventory?source=key2drive` liefert den Zeitstempel
und die Anzahl aus derselben Quelle, bei einer Störung HTTP 503. Dieser Abruf
benötigt weder eine Sprachsitzung noch einen xAI-Aufruf.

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
