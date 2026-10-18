-- Befehls-Bridge (docs/adr/0011-befehls-bridge.md, D-2): nur lesen, welche Messreihe je
-- Gerät läuft, für stop ohne Run-Nummer (C-1).
--
-- Nicht in den Default Privileges aus 001_base.sql: Sonst bekäme cmd_bridge SELECT auf
-- jede künftige Tabelle. SELECT auf die View reicht, PostgreSQL prüft die Tabellen
-- dahinter mit den Rechten ihres Eigentümers (migrator). Nach DROP VIEW + CREATE VIEW
-- runs_current muss eine Migration dieses GRANT wiederholen (CREATE OR REPLACE behält es).

GRANT USAGE ON SCHEMA public TO cmd_bridge;
GRANT SELECT ON runs_current TO cmd_bridge;
