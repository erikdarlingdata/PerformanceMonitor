/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace Darling.Tests;

/// <summary>
/// The tag, schema history, analysis finding and known pattern families of the speed-budget seed (#11715, part F3b). Five reads answered empty on the
/// generic seed: the tag rollup and the tag rule dry run need tags, a tag map and sightings of the query hashes the seed holds, the schema reads need
/// later versions of objects and definitions under the names the harness looks up, and the findings and known pattern reads need the rows the analysis
/// store writes and the web admin saves. The counts are our own round numbers, never a field measurement.
/// </summary>
internal static partial class DarlingSpeedBudgetStore
{
    /// <summary>The query hashes tagged or sighted a server holds (the generic seed draws hashes from <see cref="HashPool"/>), by server kind at scale 1.0.</summary>
    private static int TaggedHashes(DarlingSeededServer server, double scale) =>
        Math.Min(HashPool, Math.Max(300, (int)Math.Round(server.Kind switch
        {
            DarlingSeededServerKind.Busy => 4000,
            DarlingSeededServerKind.Blocking => 2000,
            _ => 300,
        } * scale)));

    /// <summary>Objects named <c>object_name_0</c> to <c>object_name_24</c>: the values the generic seed writes into every <c>object_name</c> column, which a read keyed on the busiest object name looks up.</summary>
    private const int GenericObjectNames = 25;

    private const int GenericObjectIdBase = 5000;

    /// <summary>Inventory tables get a later version when their index in the database is one more than a multiple of this.</summary>
    private const int ObjectVersionEvery = 20;

    /// <summary>The span in hours over which the later versions are spread, so some fall in a one-day window and all in the week.</summary>
    private const int ObjectVersionSpanHours = 160;

    private static string ObjectsTs(DateTime value) => "TIMESTAMP '" + value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";

    /// <summary>The <c>collect.schema_objects</c> columns but the identity <c>version_id</c>.</summary>
    private const string SchemaObjectColumns =
        "server_id, ag_group_id, ag_name, database_name, object_id, schema_name, object_name, object_type, valid_from, valid_to, change_kind, detected_by, detected_on_server_id, "
        + "modify_date, definition_hash, change_login, change_app, change_host, temporal_type, history_table, is_memory_optimized, durability, partition_scheme, partition_column, "
        + "lock_escalation, is_schema_bound, is_indexed, view_definition";

    private static readonly string[] SchemaChildTables = ["schema_columns", "schema_indexes", "schema_constraints", "schema_triggers"];

    /// <summary>
    /// Writes the tag, schema history, finding and known pattern rows (#11715). It runs after the day loop: the schema steps change versions the inventory wrote,
    /// and the tag map is keyed on the query hashes the generic rows hold.
    /// </summary>
    private static async Task WriteSqlServerObjectsAsync(
        NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime end, double scale, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var endTs = ObjectsTs(end);
        var sqlServers = servers.Where(s => s.Kind != DarlingSeededServerKind.PostgreSql).ToList();

        /* The tag tree first, because the rules and the map name its ids. A leaf name starts with its parent's name, so a tag comment in a statement names one tag. */
        await RunStatementsAsync(dataSource,
        [
            new Statement("query_tags",
                "INSERT INTO config.query_tags (name, sort_order) SELECT n, row_number() OVER (ORDER BY n) FROM unnest(ARRAY['Orders', 'Reporting', 'Batch', 'Integration', 'Maintenance']) AS u(n)"),
        ], rows, ct);
        await RunStatementsAsync(dataSource,
        [
            new Statement("query_tags",
                "INSERT INTO config.query_tags (name, parent_id, sort_order) SELECT p.name || c.n, p.id, c.o FROM config.query_tags AS p CROSS JOIN (VALUES ('Reads', 1), ('Writes', 2)) AS c(n, o) WHERE p.parent_id IS NULL"),
        ], rows, ct);

        /* A rule for each of the first four leaf tags (on a caller field each) and the rule that reads a tag out of the statement text. */
        await RunStatementsAsync(dataSource,
        [
            new Statement("query_tag_rules",
                "INSERT INTO config.query_tag_rules (tag_id, priority, enabled, server_id, match_field, pattern, created_by) "
                + "SELECT t.id, 100 + t.n, TRUE, NULL::integer, (ARRAY['application', 'login', 'host', 'database'])[t.n], (ARRAY['App.Service1', 'app_login_2', 'APPHOST03', 'SeedDb001'])[t.n], 'seed' "
                + "FROM (SELECT id, row_number() OVER (ORDER BY id)::int AS n FROM config.query_tags WHERE parent_id IS NOT NULL) AS t WHERE t.n <= 4 "
                + "UNION ALL SELECT NULL, 500, TRUE, NULL, 'text_tag', '/* tag:NAME */', 'seed'"),
        ], rows, ct);

        var statements = new List<Statement>();
        foreach (var server in sqlServers)
        {
            var id = server.ServerId.ToString(CultureInfo.InvariantCulture);
            var name = "'" + server.ServerName + "'";
            var idBase = (long)server.ServerId * 10_000_000_000L;
            var tagged = TaggedHashes(server, scale);
            var hashKey = "'0x' || upper(substr(md5(g::text || 'query_hash'), 1, 16))";
            var databases = Math.Max(1, (int)Math.Round(QueryDatabases * server.Scale));
            var callerKey = "'App.Service' || (g % 15) || chr(31) || 'app_login_' || (g % 20) || chr(31) || 'APPHOST' || lpad((g % 40)::text, 2, '0') || chr(31) || 'SeedDb' || lpad((g % " + databases + ")::text, 3, '0')";

            /* Sightings the collectors record: one row a hash key with the caller fields and a text sample (every seventh carries a tag comment the text rule reads), seen across
               the week, and one row a caller key. */
            statements.Add(new Statement("query_tag_sightings",
                "INSERT INTO collect.query_tag_sightings (server_id, key_kind, key, database_name, object_name, application_name, login_name, host_name, text_sample, first_seen, last_seen, seen_count) "
                + $"SELECT {id}, 'hash', {hashKey}, 'SeedDb' || lpad((g % {databases})::text, 3, '0'), 'Orders' || (g % 40), 'App.Service' || (g % 15), 'app_login_' || (g % 20), "
                + "'APPHOST' || lpad((g % 40)::text, 2, '0'), 'SELECT o.col_' || (g % 20) || ' FROM dbo.Orders' || (g % 40) || ' AS o WHERE o.k = @k' || CASE WHEN g % 7 = 0 THEN ' /* tag:' || (ARRAY['OrdersReads', 'OrdersWrites'])[1 + g % 2] || ' */' ELSE '' END, "
                + $"{endTs} - INTERVAL '8 days', {endTs} - (g % 160) * INTERVAL '1 hour' - INTERVAL '10 minutes', 1 + g % 50 FROM generate_series(0, {tagged - 1}) AS g"));
            statements.Add(new Statement("query_tag_sightings",
                "INSERT INTO collect.query_tag_sightings (server_id, key_kind, key, database_name, application_name, login_name, host_name, first_seen, last_seen, seen_count) "
                + $"SELECT {id}, 'caller', {callerKey}, 'SeedDb' || lpad((g % {databases})::text, 3, '0'), 'App.Service' || (g % 15), 'app_login_' || (g % 20), "
                + $"'APPHOST' || lpad((g % 40)::text, 2, '0'), {endTs} - INTERVAL '8 days', {endTs} - (g % 160) * INTERVAL '1 hour' - INTERVAL '10 minutes', 1 + g % 50 FROM generate_series(0, 299) AS g ON CONFLICT DO NOTHING"));

            /* The tag map the builder materialises: a leaf tag for each sighted hash and caller key, from the rule that matched it. */
            statements.Add(new Statement("query_tag_map",
                "INSERT INTO config.query_tag_map (server_id, key_kind, key, tag_id, source, rule_id, matched_field, matched_value, built_at) "
                + $"SELECT {id}, 'hash', {hashKey}, l.ids[1 + g % l.n], 'rule', r.id, 'application', 'App.Service' || (g % 15), {endTs} "
                + "FROM (SELECT array_agg(id ORDER BY id) AS ids, count(*)::int AS n FROM config.query_tags WHERE parent_id IS NOT NULL) AS l "
                + "CROSS JOIN (SELECT min(id) AS id FROM config.query_tag_rules) AS r "
                + $"CROSS JOIN generate_series(0, {tagged - 1}) AS g ON CONFLICT DO NOTHING"));
            statements.Add(new Statement("query_tag_map",
                "INSERT INTO config.query_tag_map (server_id, key_kind, key, tag_id, source, rule_id, matched_field, matched_value, built_at) "
                + $"SELECT {id}, 'caller', {callerKey}, l.ids[1 + g % l.n], 'rule', r.id, 'application', 'App.Service' || (g % 15), {endTs} "
                + "FROM (SELECT array_agg(id ORDER BY id) AS ids, count(*)::int AS n FROM config.query_tags WHERE parent_id IS NOT NULL) AS l "
                + "CROSS JOIN (SELECT min(id) AS id FROM config.query_tag_rules) AS r "
                + "CROSS JOIN generate_series(0, 299) AS g ON CONFLICT DO NOTHING"));

            /* Findings a scheduled analysis pass stores (PgFindingStore.InsertFindingSql): two passes a day, two findings a pass, over the week. */
            statements.Add(new Statement("analysis_findings",
                "INSERT INTO analysis_findings (finding_id, analysis_time, server_id, server_name, database_name, time_range_start, time_range_end, severity, confidence, category, "
                + "story_path, story_path_hash, story_text, root_fact_key, root_fact_value, leaf_fact_key, leaf_fact_value, fact_count, incident_id, remediation_action_json) "
                + $"SELECT {idBase + 9_500_000_000L} + g * 10 + f, {endTs} - g * INTERVAL '12 hours' - INTERVAL '30 minutes', {id}, {name}, CASE WHEN f = 1 THEN 'SeedDb000' END, "
                + $"{endTs} - g * INTERVAL '12 hours' - INTERVAL '4 hours' - INTERVAL '30 minutes', {endTs} - g * INTERVAL '12 hours' - INTERVAL '30 minutes', 0.4 + 0.1 * f, 0.7, "
                + "(ARRAY['cpu', 'io'])[1 + f], (ARRAY['SOS_SCHEDULER_YIELD > CPU pressure', 'PAGEIOLATCH_SH > data file read latency'])[1 + f], "
                + "encode(sha256(convert_to((ARRAY['SOS_SCHEDULER_YIELD > CPU pressure', 'PAGEIOLATCH_SH > data file read latency'])[1 + f], 'UTF8')), 'hex'), "
                + "(ARRAY['The CPU waited on the scheduler for a large share of the window.', 'Reads waited on the data files for a large share of the window.'])[1 + f], "
                + "(ARRAY['SOS_SCHEDULER_YIELD', 'PAGEIOLATCH_SH'])[1 + f], 20 + g, (ARRAY['cpu_percent', 'avg_read_latency_ms'])[1 + f], 30 + g, 3, "
                + "'incident-' || (g / 2) || '-' || f, NULL FROM generate_series(0, 13) AS g CROSS JOIN generate_series(0, 1) AS f"));

            /* Definitions the object read finds by the busiest names: a table named as the generic rows name theirs, in every database, as a copy of an inventory table (its children follow). */
            statements.Add(new Statement("schema_objects",
                $"INSERT INTO collect.schema_objects ({SchemaObjectColumns}) SELECT server_id, ag_group_id, ag_name, database_name, {GenericObjectIdBase} + n.n, schema_name, 'object_name_' || n.n, object_type, "
                + "valid_from, NULL, 'baseline', detected_by, detected_on_server_id, modify_date, sha256(convert_to('object_name_' || n.n, 'UTF8')), NULL, NULL, NULL, temporal_type, history_table, "
                + "is_memory_optimized, durability, partition_scheme, partition_column, lock_escalation, is_schema_bound, is_indexed, view_definition "
                + $"FROM collect.schema_objects AS o CROSS JOIN generate_series(0, {GenericObjectNames - 1}) AS n(n) WHERE o.server_id = {id} AND o.object_id = 1000 + n.n AND o.valid_to IS NULL"));
        }

        /* Known patterns the web admin saves: an all-servers nightly job window, and two per-server entries. */
        statements.Add(new Statement("config_known_patterns",
            "INSERT INTO config.config_known_patterns (server_id, metric_name, time_of_day, time_zone, window_minutes, note, created_by) VALUES "
            + "(NULL, 'cpu_percent', '02:00', 'UTC', 60, 'Nightly index maintenance runs here, high CPU is expected.', 'seed'), "
            + "(NULL, NULL, '23:30', 'UTC', 30, 'Month end reporting loads the busiest servers.', 'seed'), "
            + $"({sqlServers[0].ServerId}, 'wait_percent', '06:00', 'UTC', 45, 'The backup window raises IO waits.', 'seed')"));

        await RunStatementsAsync(dataSource, statements, rows, ct);

        /* The map now matches the rules it was built from. */
        await RunStatementsAsync(dataSource,
            [new Statement("query_tag_state", "UPDATE config.query_tag_state SET built_version = rules_version, updated_at = now() WHERE id = 1")], rows, ct);

        /* The children of the generic tables: copies of the source table's rows, on the new version. */
        var children = new List<Statement>();
        foreach (var table in SchemaChildTables)
        {
            foreach (var server in sqlServers)
            {
                var id = server.ServerId.ToString(CultureInfo.InvariantCulture);
                children.Add(new Statement(table,
                    $"INSERT INTO collect.{table} SELECT (jsonb_populate_record(NULL::collect.{table}, to_jsonb(c) || jsonb_build_object('version_id', g.version_id))).* "
                    + $"FROM collect.{table} AS c JOIN collect.schema_objects AS s ON s.version_id = c.version_id "
                    + $"JOIN collect.schema_objects AS g ON g.server_id = s.server_id AND g.database_name = s.database_name AND g.object_id = s.object_id + {GenericObjectIdBase - 1000} AND g.valid_to IS NULL "
                    + $"WHERE s.server_id = {id} AND s.valid_to IS NULL AND s.object_id < {GenericObjectIdBase} AND g.object_id >= {GenericObjectIdBase}"));
            }
        }

        /* The column statistics of the generic tables: the source table's rows under the generic table's object id and name, so a current table always has statistics that name its object id. */
        foreach (var server in sqlServers)
        {
            var id = server.ServerId.ToString(CultureInfo.InvariantCulture);
            children.Add(new Statement("column_stats",
                "INSERT INTO collect.column_stats SELECT (jsonb_populate_record(NULL::collect.column_stats, to_jsonb(c) || jsonb_build_object('object_id', g.object_id, 'object_name', g.object_name))).* "
                + "FROM collect.column_stats AS c JOIN collect.schema_objects AS s ON s.server_id = c.server_id AND s.database_name = c.database_name AND s.object_id = c.object_id "
                + $"JOIN collect.schema_objects AS g ON g.server_id = s.server_id AND g.database_name = s.database_name AND g.object_id = s.object_id + {GenericObjectIdBase - 1000} AND g.valid_to IS NULL "
                + $"WHERE s.server_id = {id} AND s.valid_to IS NULL AND s.object_id < {GenericObjectIdBase} AND g.object_id >= {GenericObjectIdBase}"));
        }

        await RunStatementsAsync(dataSource, children, rows, ct);

        /* A later version of every twentieth table, at a time inside the week: the new version is current and altered, the baseline closes at its start. */
        var versions = new List<Statement>();
        foreach (var server in sqlServers)
        {
            var id = server.ServerId.ToString(CultureInfo.InvariantCulture);
            versions.Add(new Statement("schema_objects",
                $"INSERT INTO collect.schema_objects ({SchemaObjectColumns}) SELECT server_id, ag_group_id, ag_name, database_name, object_id, schema_name, object_name, object_type, "
                + $"{endTs} - (1 + (object_id * 37) % {ObjectVersionSpanHours}) * INTERVAL '1 hour', NULL, 'altered', 'reconcile', detected_on_server_id, "
                + $"{endTs} - (1 + (object_id * 37) % {ObjectVersionSpanHours}) * INTERVAL '1 hour', sha256(convert_to(object_name || 'v2', 'UTF8')), 'app_login_' || (object_id % 20), "
                + "'App.Service' || (object_id % 15), 'APPHOST' || lpad((object_id % 40)::text, 2, '0'), temporal_type, history_table, is_memory_optimized, durability, partition_scheme, "
                + "partition_column, lock_escalation, is_schema_bound, is_indexed, view_definition "
                + $"FROM collect.schema_objects WHERE server_id = {id} AND valid_to IS NULL AND change_kind = 'baseline' AND object_type = 'U' AND object_id < 1400 AND (object_id - 1000) % {ObjectVersionEvery} = 1"));
        }

        await RunStatementsAsync(dataSource, versions, rows, ct);

        var closes = new List<Statement>();
        foreach (var server in sqlServers)
        {
            var id = server.ServerId.ToString(CultureInfo.InvariantCulture);
            closes.Add(new Statement("schema_objects",
                "UPDATE collect.schema_objects AS o SET valid_to = n.valid_from FROM collect.schema_objects AS n "
                + $"WHERE o.server_id = {id} AND n.server_id = {id} AND o.database_name = n.database_name AND o.object_id = n.object_id AND o.valid_to IS NULL AND o.change_kind = 'baseline' "
                + $"AND n.change_kind = 'altered' AND n.valid_to IS NULL AND n.valid_from > {endTs} - INTERVAL '169 hours' AND n.object_id < 1400"));
        }

        await RunStatementsAsync(dataSource, closes, rows, ct);

        /* The children of the new versions are the closed version's rows on the new one, and the closed version's rows stop being current. */
        var carry = new List<Statement>();
        foreach (var table in SchemaChildTables)
        {
            foreach (var server in sqlServers)
            {
                var id = server.ServerId.ToString(CultureInfo.InvariantCulture);
                carry.Add(new Statement(table,
                    $"INSERT INTO collect.{table} SELECT (jsonb_populate_record(NULL::collect.{table}, to_jsonb(c) || jsonb_build_object('version_id', n.version_id, 'is_current', TRUE))).* "
                    + $"FROM collect.{table} AS c JOIN collect.schema_objects AS o ON o.version_id = c.version_id "
                    + "JOIN collect.schema_objects AS n ON n.server_id = o.server_id AND n.database_name = o.database_name AND n.object_id = o.object_id AND n.valid_from = o.valid_to AND n.change_kind = 'altered' "
                    + $"WHERE o.server_id = {id} AND o.object_id < 1400 AND o.valid_to > {endTs} - INTERVAL '169 hours' AND n.valid_to IS NULL"));
            }
        }

        await RunStatementsAsync(dataSource, carry, rows, ct);

        var flips = SchemaChildTables.Select(table => new Statement(table,
            $"UPDATE collect.{table} AS c SET is_current = FALSE FROM collect.schema_objects AS o WHERE o.version_id = c.version_id AND o.valid_to IS NOT NULL AND c.is_current")).ToList();
        await RunStatementsAsync(dataSource, flips, rows, ct);
    }
}
