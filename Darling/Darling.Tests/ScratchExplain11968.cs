using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

[Collection("live-postgres")]
public sealed class ScratchExplain11968
{
    [Fact]
    public async Task Explain()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "no pg");
        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var lines = new List<string>();
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            async Task Exec(string sql) { await using var c = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 }; await c.ExecuteNonQueryAsync(ct); }
            await Exec("INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, engine_kind) SELECT 100 + n, 's' || n, 's' || n, TRUE, 0, 'SqlServer' FROM generate_series(0, 44) n");
            await Exec("INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) SELECT (s.n * 100000 + h.n * 1000 + d.n)::bigint, (now() at time zone 'utc') - h.n * INTERVAL '20 minutes' - s.n * INTERVAL '1 second', 100 + s.n, 's', 'Db' || d.n, d.n + 5, CASE WHEN d.n = 3 THEN 'SUSPECT' ELSE 'ONLINE' END, FALSE FROM generate_series(0,44) s(n), generate_series(0,60) h(n), generate_series(0,19) d(n)");
            await Exec("INSERT INTO collect.agent_alerts (collection_id, collection_time, server_id, server_name, alert_id, alert_name, enabled, event_source, message_id, severity, delay_between_responses, occurrence_count, has_notification, operator_count) SELECT (s.n * 100000 + h.n * 100 + a.n)::bigint + 50000000000, (now() at time zone 'utc') - h.n * INTERVAL '15 minutes' - s.n * INTERVAL '1 second', 100 + s.n, 's', a.n + 1, 'Severity ' || a.n, TRUE, 'MSSQLSERVER', 0, 19 + a.n, 300, h.n, 1, 1 FROM generate_series(0,44) s(n), generate_series(0,2000) h(n), generate_series(0,11) a(n)");
            await Exec("INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name, data_type, type_precision, last_value, seed_value, increment_value, percent_used, skip_reason) SELECT (s.n * 1000000 + g.n * 10000 + d.n * 100 + t.n)::bigint + 90000000000, (now() at time zone 'utc') - INTERVAL '30 minutes' - g.n * INTERVAL '1 day' - s.n * INTERVAL '1 second', 100 + s.n, 's', 'Db' || d.n, CASE WHEN t.n > 0 THEN 'dbo' END, CASE WHEN t.n > 0 THEN 'T' || t.n END, CASE WHEN t.n > 0 THEN 'Id' END, CASE WHEN t.n > 0 THEN 'int' END, CASE WHEN t.n > 0 THEN 10 END, CASE WHEN t.n > 0 THEN 100000000 + t.n * 250000000 END, CASE WHEN t.n > 0 THEN 1 END, CASE WHEN t.n > 0 THEN 1 END, CASE WHEN t.n > 0 THEN (100000000 + t.n * 250000000) * 100.0 / 2147483647 END, NULL FROM generate_series(0,44) s(n), generate_series(0,29) g(n), generate_series(0,19) d(n), generate_series(0,6) t(n)");
            await Exec("ANALYZE");
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var ids = Enumerable.Range(100, 45).ToList();
            var now = DateTime.UtcNow;
            async Task OldWay()
            {
                var lanes = ids.Chunk(5).ToList();
                await Task.WhenAll(lanes.Select(async lane => { foreach (var id in lane) { await viewer.GetIdentityCapacityCardAsync(id, now, ct); await viewer.GetDatabaseStatesAsync(id, now, ct); await viewer.GetAgentAlertGapsAsync(id, now, ct); } }));
            }
            async Task NewWay()
            {
                await Task.WhenAll(viewer.ReadIdentityCapacityExtraAsync(ids, now, ct), viewer.ReadDatabaseStatesExtraAsync(ids, now, ct), viewer.ReadAgentAlertGapsExtraAsync(ids, now, ct));
            }
            await OldWay(); await NewWay();
            var oldT = new List<long>(); var newT = new List<long>();
            for (var i = 0; i < 7; i++)
            {
                var w = Stopwatch.StartNew(); await OldWay(); oldT.Add(w.ElapsedMilliseconds);
                w.Restart(); await NewWay(); newT.Add(w.ElapsedMilliseconds);
            }
            lines.Add($"old ms: {string.Join(",", oldT)} median {oldT.Order().ElementAt(3)}");
            lines.Add($"new ms: {string.Join(",", newT)} median {newT.Order().ElementAt(3)}");
            var idArray = ids.ToArray();
            var floor = DateTime.SpecifyKind(now.AddHours(-2), DateTimeKind.Unspecified);
            async Task Explain(string label, string sql, params NpgsqlParameter[] ps)
            {
                await using var c = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + sql, connection) { CommandTimeout = 300 };
                foreach (var p in ps) c.Parameters.Add(p);
                var plan = new List<string>();
                await using var r = await c.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct)) plan.Add(r.GetString(0));
                var seq = plan.Count(l => l.Contains("Seq Scan"));
                var rows = plan.Where(l => l.Contains("Execution Time") || l.Contains("Planning Time")).Select(l => l.Trim());
                lines.Add($"{label}: seqscans={seq} {string.Join(" ", rows)} lines={plan.Count}");
                foreach (var l in plan.Where(l => l.Contains("Seq Scan"))) lines.Add("   " + l.Trim());
                foreach (var l in plan.Where(l => l.Contains("Buffers: shared") && !l.Contains("Planning")).Take(1)) lines.Add("   top " + l.Trim());
            }
            NpgsqlParameter Arr() => new() { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = idArray };
            NpgsqlParameter Ts(DateTime t) => new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(t, DateTimeKind.Unspecified) };
            await Explain("states fleet", DarlingDatabaseStateDeviations.FleetSinceSql, Arr(), Ts(now.AddHours(-2)));
            await Explain("states one server", DarlingDatabaseStateDeviations.SinceSql, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 100 }, Ts(now.AddHours(-2)));
            await Explain("alerts fleet", DarlingAgentAlertReader.FleetAlertsSql, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 0 }, Ts(now.AddHours(-2)), Ts(now), Arr());
            await Explain("alerts one server", DarlingAgentAlertReader.AlertsSql, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 100 }, Ts(now.AddHours(-2)), Ts(now));
            await Explain("identity fleet", DarlingIdentityCapacityReader.FleetScanSql, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 0 }, Ts(now.AddHours(-168)), Ts(now), DatabaseFilter.All.Parameter(), Arr());
            await Explain("identity one server", DarlingIdentityCapacityReader.ScanSql(DatabaseFilter.All), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 100 }, Ts(now.AddHours(-168)), Ts(now), DatabaseFilter.All.Parameter());
            await Explain("snapshot fleet", DarlingIdentityCapacityReader.FleetSnapshotSql, Arr(), Ts(now.AddHours(-6)), Ts(now));
        }
        finally
        {
            await scratch.DisposeAsync();
        }

        File.WriteAllLines("explain11968.txt", lines);
        Assert.Fail(string.Join("\n", lines.Select(l => l.Length > 260 ? l[..260] : l)));
    }
}
