-- Throwaway branch only. run-ui-smoke.ps1 applies it right after seed.sql.
-- Three SQL Servers without any event row. Only their collection_log differs:
--   Ev A: no run between 40 and 20 minutes back. Ev B: one cut-off buffer run 30 minutes back. Ev C: one run with lost events 30 minutes back.
\set ON_ERROR_STOP on
INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, sql_major_version, engine_kind, created_date, modified_date)
SELECT server_id, host, name, is_enabled, 3, 16, 'sqlserver', now() - interval '7 days', now()
FROM config.config_monitored_servers WHERE host LIKE 'ev-_.example.test'
ON CONFLICT (server_id) DO UPDATE SET display_name = EXCLUDED.display_name, is_enabled = EXCLUDED.is_enabled,
    sql_engine_edition = 3, sql_major_version = 16, engine_kind = 'sqlserver';
CREATE TEMP TABLE look_now AS SELECT :'anchor'::timestamp AS t;
DELETE FROM collect.collection_log WHERE server_id IN (SELECT server_id FROM config.config_monitored_servers WHERE host LIKE 'ev-_.example.test');
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
SELECT 99000000 + row_number() OVER (), s.server_id, s.host, c.name, x.at, 20, 'SUCCESS', 0,
    CASE WHEN s.host = 'ev-b.example.test' AND c.name IN ('system_health_events', 'deadlocks', 'blocked_process_report') AND x.at = n.t - interval '30 minutes'
         THEN 'ring_buffer_truncated=1; ring_buffer_events_hidden=1200; newest_visible_event_age_s=5400'
         WHEN s.host = 'ev-c.example.test' AND c.name IN ('blocked_process_report', 'deadlocks', 'long_query_completions') AND x.at = n.t - interval '30 minutes'
         THEN 'ring_buffer_evicted=37'
         WHEN s.host = 'ev-a.example.test' AND x.at = n.t - interval '20 minutes' THEN 'xe_session_restarted=1' END
FROM look_now n
CROSS JOIN config.config_monitored_servers s
CROSS JOIN (VALUES ('blocked_process_report', 1), ('deadlocks', 5), ('system_health_events', 5), ('default_trace_events', 5), ('long_query_completions', 5)) c(name, every)
CROSS JOIN LATERAL generate_series(n.t - interval '1560 minutes', n.t, c.every * interval '1 minute') x(at)
WHERE s.host LIKE 'ev-_.example.test'
  AND NOT (s.host = 'ev-a.example.test' AND x.at > n.t - interval '40 minutes' AND x.at < n.t - interval '20 minutes');
SELECT server_name || ' ' || collector_name || ' runs ' || count(*) || ' notes ' || count(error_message) || ' last ' || max(collection_time)
FROM collect.collection_log WHERE server_name LIKE 'ev-_.example.test' GROUP BY server_name, collector_name ORDER BY 1;
INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, enabled)
SELECT server_id, 'long_query_completions', 5, TRUE FROM config.config_monitored_servers WHERE host LIKE 'ev-_.example.test';
