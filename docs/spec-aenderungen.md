# Offene Änderungen am Nachrichtenschema

Sammelliste der Änderungen, die die Datenpipeline am Nachrichtenschema (Spec) braucht. Das Schema wird in einem separaten Repo aus Pydantic-Modellen erzeugt (Paket `datenspec`), hier eingebunden als Submodul `external/Thesis-Datenspec`. Die Liste wird während des DB-Aufbaus ergänzt und danach gesammelt im Schema-Repo umgesetzt.

Stand: 2026-10-18, Basis: `datenspec` v0.5.5, Schema `v2`

## Zu ändern

Keine offenen Änderungen.

## Zu entscheiden

Keine offenen Punkte.

## Umgesetzt

In `datenspec` v0.3.0 (Schema `v2` direkt geändert, weil es noch keine Daten gab; `v` bleibt 2). Einzelheiten in [ADR 0002](adr/0002-rohdaten-db-spalten.md#schemaänderungen-in-datenspec-v030).

| # | Änderung |
|---|---|
| 1 | Neuer Typ `tag` |
| 2 | Topic `thesis/laptop/tag` |
| 3 | Pflichtfeld `variety` in `session` |
| 4 | Konsistenzregeln wie in der DB (`sd.free ≤ sd.total`, `buf.fill ≤ buf.cap`, `ntp.last_up ≤ up`, `peak_nm = null` für vis, Start und Ende im selben Boot) |
| A | `session.desc`, `session.setup`, `session.by` entfernt |

Nicht umgesetzt, weil verworfen: **B** (`info.leds[].pin` entfernen). Die Pins bleiben im Schema und werden in `boots` gespeichert.

## Umsetzung im Schema-Repo

Beim Umsetzen: Modelle ändern, JSON-Schemas und Topics neu erzeugen, Tests mit gültigen und ungültigen Beispielnachrichten ergänzen, neuen Tag setzen, danach in diesem Repo das Submodul auf den neuen Stand setzen (`git -C external/Thesis-Datenspec checkout <tag>`, dann `uv lock`) und den Submodul-Stand mitcommitten. Anschließend ADR 0002 und `docs/architecture.md` anpassen und diese Liste leeren.
