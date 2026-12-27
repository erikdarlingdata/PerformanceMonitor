/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the
   shared one, so it is not serialized against the live-postgres collection. */

/// <summary>
/// Drift guard for the web UI smoke check (#5701). <c>tools/ui-smoke/seed.sql</c> writes straight into the collector
/// tables, so a migration that renames or drops a column, or adds a NOT NULL one, breaks the seed. Without this
/// class that shows up only in the separate UI smoke workflow (which a Darling change does not trigger); here it
/// fails the PG shards on the very pull request that changed the schema.
/// <para>The test migrates a scratch store, registers the servers the smoke config registers
/// (<c>tools/ui-smoke/darling.ui-smoke.json</c>), applies the seed with the runtime's own <c>psql</c> (the seed uses
/// psql variables, which Npgsql cannot run), and asserts the row counts <c>tools/ui-smoke/pages.json</c> depends on.
/// A count here changing means the page expectations change with it.</para>
/// </summary>
public sealed class UiSmokeSeedAppliesLiveTests
{
    [Fact]
    public async Task SeedSql_AppliesAfterMigrate_AndWritesTheRowsThePagesExpect()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the UI smoke seed drift guard (it mints its own scratch database).");
        var runtime = Environment.GetEnvironmentVariable("DARLING_TEST_PGRUNTIME");
        var psql = string.IsNullOrEmpty(runtime) ? null : Path.Combine(runtime, "pgsql", "bin", "psql.exe");
        Assert.SkipWhen(psql is null || !File.Exists(psql),
            "Set DARLING_TEST_PGRUNTIME to the extracted pg-runtime folder: the seed is applied with its psql.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var csb = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using var source = NpgsqlDataSource.Create(csb.ConnectionString);
        await using (var connection = new NpgsqlConnection(csb.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, null, ct);
        }

        /* What the service writes from darling.ui-smoke.json when it starts: the config registry rows the seed reads. */
        await using (var command = source.CreateCommand(@"
INSERT INTO config.config_monitored_servers (server_id, name, host, auth, is_enabled, created_at, engine)
VALUES (101, 'ui-sql', '127.0.0.1,1', 'integrated', TRUE, now() AT TIME ZONE 'UTC', 'sqlserver'),
       (102, 'ui-pg',  '127.0.0.1',   'sql',        TRUE, now() AT TIME ZONE 'UTC', 'postgres'),
       (103, 'ui-long-name-sql-server-production-east-region-cluster-demo-01-primary', '127.0.0.2,1', 'integrated', TRUE, now() AT TIME ZONE 'UTC', 'sqlserver'),
       (104, 'ui-down-sql', '127.0.0.3,1', 'integrated', TRUE, now() AT TIME ZONE 'UTC', 'sqlserver'),
       (105, 'ui-cloud-pg', '127.0.0.4', 'sql', TRUE, now() AT TIME ZONE 'UTC', 'postgres'),
       (106, 'ui-cloud-sql', '127.0.0.5,1', 'integrated', TRUE, now() AT TIME ZONE 'UTC', 'sqlserver')"))
        {
            await command.ExecuteNonQueryAsync(ct);
        }

        var seed = Path.Combine(RepoRoot(), "tools", "ui-smoke", "seed.sql");
        Assert.True(File.Exists(seed), "tools/ui-smoke/seed.sql not found at " + seed);

        var info = new ProcessStartInfo(psql!)
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        foreach (var a in new[] { "-h", csb.Host!, "-p", csb.Port.ToString(System.Globalization.CultureInfo.InvariantCulture), "-U", csb.Username!,
                     "-d", scratch.DatabaseName, "-v", "ON_ERROR_STOP=1", "-X", "-q", "-t", "-A", "-f", seed })
        {
            info.ArgumentList.Add(a);
        }
        if (!string.IsNullOrEmpty(csb.Password))
        {
            info.Environment["PGPASSWORD"] = csb.Password;
        }

        using var process = Process.Start(info)!;
        var stderrTask = process.StandardError.ReadToEndAsync(ct);
        var stdoutTask = process.StandardOutput.ReadToEndAsync(ct);
        await process.WaitForExitAsync(ct);
        var stderr = await stderrTask;
        _ = await stdoutTask;
        Assert.True(process.ExitCode == 0, "seed.sql failed against a freshly migrated store (a schema change broke it?): " + stderr.Trim());

        async Task<long> CountAsync(string table, string where)
        {
            await using var count = source.CreateCommand($"SELECT count(*) FROM {table} WHERE {where}");
            return (long)(await count.ExecuteScalarAsync(ct))!;
        }

        const string sql = "server_id = (SELECT server_id FROM config.config_monitored_servers WHERE name = 'ui-sql')";
        const string pg = "server_id = (SELECT server_id FROM config.config_monitored_servers WHERE name = 'ui-pg')";

        /* The counts pages.json relies on. */
        Assert.Equal(360, await CountAsync("collect.cpu_utilization_stats", sql));
        Assert.Equal(360, await CountAsync("collect.memory_stats", sql));
        Assert.Equal(4 * 360, await CountAsync("collect.wait_stats", sql));
        Assert.Equal(2 * 360, await CountAsync("collect.file_io_stats", sql));
        /* 14 queries (the last two in a 77-character database name) x 36, plus the 300 one-collection queries of BulkDb (#7479). */
        Assert.Equal((14 * 36) + 300, await CountAsync("collect.query_stats", sql));
        Assert.Equal(1, await CountAsync("collect.server_properties", sql));
        Assert.Equal(8, await CountAsync("collect.database_size_stats", sql));
        Assert.Equal(5 * 72, await CountAsync("collect.collection_log", sql));
        Assert.Equal(2, await CountAsync("collect.blocked_process_reports", sql));
        Assert.Equal(1, await CountAsync("collect.deadlocks", sql));
        Assert.Equal(2, await CountAsync("collect.analysis_findings", sql));
        Assert.Equal(1, await CountAsync("config.config_alert_log", sql));
        Assert.Equal(2, await CountAsync("collect.ag_replica_states", sql));
        Assert.Equal(4, await CountAsync("collect.ag_database_replica_states", sql));
        /* #/triage names the alert by its metric: the seeded row carries the name the High CPU notebook template is keyed on. */
        Assert.Equal(1, await CountAsync("config.config_alert_log", sql + " AND metric_name = 'High CPU'"));

        /* The #/ag page reads through DarlingAgReader: one group, two replicas, and a database grid of four rows (each
           database once per replica). pages.json asserts exactly that grid, so the seed and the reader must agree. */
        Assert.Equal(1, await DarlingAgReader.GetAvailabilityGroupCountAsync(source, null, ct));
        var ag = await DarlingAgReader.GetAgHealthAsync(source, null, DateTime.UtcNow, responseByteBudget: null, cancellationToken: ct);
        var group = Assert.Single(ag.AvailabilityGroups);
        Assert.Equal("SalesAG", group.AgName);
        Assert.Equal(2, group.Replicas.Count);
        Assert.Equal(4, group.Databases.Count);

        /* #8841: the long-name server's fleet card shows an Identity capacity tile with data and a runnable-threads reason. */
        const string longName = "server_id = (SELECT server_id FROM config.config_monitored_servers WHERE name = 'ui-long-name-sql-server-production-east-region-cluster-demo-01-primary')";
        Assert.Equal(1, await CountAsync("collect.cpu_scheduler_stats", longName + " AND total_runnable_tasks_count >= 20"));
        Assert.Equal(1, await CountAsync("collect.identity_capacity", longName + " AND column_name IS NOT NULL AND percent_used >= 70"));
        Assert.Equal(1, await CountAsync("collect.identity_capacity", longName + " AND column_name IS NULL AND skip_reason IS NULL"));

        Assert.Equal(2 * 360, await CountAsync("collect.pg_database_stats", pg));
        Assert.Equal(3 * 360, await CountAsync("collect.pg_wait_stats", pg));
        Assert.Equal(6 * 36, await CountAsync("collect.pg_statement_stats", pg));
        Assert.Equal(6, await CountAsync("collect.pg_statement_text", pg));
        Assert.Equal((3 * 72) + 7 + 1923, await CountAsync("collect.collection_log", pg));
        Assert.Equal(360 * 5, await CountAsync("collect.pg_connection_stats", pg));
        Assert.Equal(10, await CountAsync("collect.pg_server_config", pg));
        Assert.Equal(61 * 2, await CountAsync("collect.pg_database_size_stats", pg));
        Assert.Equal(66, await CountAsync("collect.pg_host_stats", pg));
        Assert.Equal(360, await CountAsync("collect.pg_cpu_utilization", pg));
        Assert.Equal(72 * 2, await CountAsync("collect.pg_wait_sampling", pg));
        Assert.Equal(9, await CountAsync("collect.pg_progress", pg));
        Assert.Equal(36 * 3, await CountAsync("collect.pg_function_stats", pg));
        Assert.Equal(36 * 3, await CountAsync("collect.pg_replication_slot_stats", pg));
        Assert.Equal(72 * 3, await CountAsync("collect.pg_replication_stats", pg));
        Assert.Equal(72, await CountAsync("collect.pg_standby_stats", pg));
        Assert.Equal(72 * 2, await CountAsync("collect.pg_autovacuum_workers", pg));
        Assert.Equal(72, await CountAsync("collect.pg_disk_usage", pg));
        Assert.Equal(6, await CountAsync("collect.pg_sequence_capacity", pg));
        Assert.Equal(31 * 2, await CountAsync("collect.pg_wraparound_stats", pg));
        Assert.Equal(3, await CountAsync("collect.pg_wraparound_tables", pg));
        Assert.Equal(72, await CountAsync("collect.pg_write_stats", pg));
        Assert.Equal(3, await CountAsync("collect.pg_index_gaps", pg));
        Assert.Equal(36 * 3, await CountAsync("collect.pg_io_stats", pg));
        Assert.Equal(1, await CountAsync("collect.pg_blocking_edges", pg));
        Assert.Equal(1, await CountAsync("collect.pg_deadlocks", pg));
        Assert.Equal(3 + 41, await CountAsync("collect.pg_log_events", pg));
        Assert.Equal(8, await CountAsync("collect.pg_schema_changes", pg));
        Assert.Equal(11, await CountAsync("collect.pg_security_checks", pg));
        Assert.Equal(12 * 6, await CountAsync("collect.pg_lock_stats", pg));
        Assert.Equal(12 * 5, await CountAsync("collect.pg_session_states", pg));
        Assert.Equal(12 * 5, await CountAsync("collect.pg_xmin_horizon", pg));
        Assert.Equal(36 * 6, await CountAsync("collect.pg_kernel_stats", pg));
        Assert.Equal(12 * 6, await CountAsync("collect.pg_predicate_stats", pg));
        Assert.Equal(6 * 6, await CountAsync("collect.pg_autovacuum_stats", pg));
        Assert.Equal(2 * 8, await CountAsync("collect.pg_plan_capture_readiness", pg));
        Assert.Equal(4, await CountAsync("collect.pg_plan_capture", pg));
        Assert.Equal(6 * 6, await CountAsync("collect.pg_table_bloat_stats", pg));
        Assert.Equal(6 * 6, await CountAsync("collect.pg_index_bloat", pg));
        Assert.Equal(6 * 6, await CountAsync("collect.pg_index_usage_stats", pg));
        Assert.Equal(2 * 6, await CountAsync("collect.pg_column_stats", pg));
        Assert.Equal(12 * 5, await CountAsync("collect.pg_buffer_usage", pg));
        Assert.Equal(2 * 2 * 8, await CountAsync("collect.pg_extension_availability", pg));
        Assert.Equal(12 * 3, await CountAsync("collect.pg_subscription_stats", pg));
        Assert.Equal(36 * 8, await CountAsync("collect.pg_slru_stats", pg));
        Assert.Equal(5 + 8 + 4, await CountAsync("collect.pg_cron_job_runs", pg));

        /* #13365: the two cloud servers. The stored flags decide whether the pages and the Viewer show their cloud panels. */
        Assert.Equal(6, await CountAsync("collect.servers", "TRUE"));
        Assert.Equal(1, await CountAsync("collect.servers", "server_id = 105 AND engine_kind = 'aurora-postgres' AND is_aws_rds"));
        Assert.Equal(1, await CountAsync("collect.servers", "server_id = 106 AND engine_kind = 'sqlserver' AND is_aws_rds"));
        Assert.Equal(2 * 360, await CountAsync("collect.pg_database_stats", "server_id = 105"));
        Assert.Equal(3 * 360, await CountAsync("collect.pg_wait_stats", "server_id = 105"));
        Assert.Equal(360, await CountAsync("collect.pg_cpu_utilization", "server_id = 105"));
        Assert.Equal((5 * 72) + 6, await CountAsync("collect.collection_log", "server_id = 105"));
        Assert.Equal(360, await CountAsync("collect.cpu_utilization_stats", "server_id = 106"));
        Assert.Equal((3 * 72) + 6, await CountAsync("collect.collection_log", "server_id = 106"));
        foreach (var (serverId, isSqlServer, members) in new[] { (105, false, 3), (106, true, 2) })
        {
            var (from, to) = (DateTime.UtcNow.AddHours(-24), DateTime.UtcNow);
            var events = await DarlingPgInstanceEventsReader.GetEventsAsync(source, serverId, from, to, null, 50, isSqlServer: isSqlServer, cancellationToken: ct);
            Assert.Equal(7, events.WindowTotal);
            var signals = await DarlingPgInstanceEventsReader.GetSignalsAsync(source, serverId, from, to, isSqlServer, ct);
            Assert.Equal(8, signals.Count);
            var snapshot = await DarlingPgInstanceEventsReader.GetClusterAsync(source, serverId, from, to, isSqlServer, ct);
            Assert.NotNull(snapshot);
            Assert.Equal(members, snapshot.Members.Count);
            Assert.Equal(2, snapshot.Maintenance.Count);
            var run = await DarlingPgInstanceEventsReader.GetClusterRunAsync(source, serverId, snapshot.CollectionTimeUtc, isSqlServer, ct);
            Assert.True(run?.ReadMaintenance);
        }

        /* #7590: the service writes every failed connect onto the registry row. The seed's trigger keeps the three columns as seeded, so the
           servers it seeded as reachable stay not-down and ui-down-sql keeps the error and the retry time pages.json is written against. */
        await DarlingObservability.MarkConnectFailedAsync(source, new PerformanceMonitor.Darling.Service.MonitoredServer { Name = "ui-sql", Host = "127.0.0.1,1", StoredServerId = 101 }, "service wrote this", null, ct, DateTime.UtcNow.AddMinutes(1));
        await DarlingObservability.MarkConnectFailedAsync(source, new PerformanceMonitor.Darling.Service.MonitoredServer { Name = "ui-down-sql", Host = "127.0.0.3,1", StoredServerId = 104 }, "service wrote this too", null, ct, DateTime.UtcNow.AddMinutes(1));
        Assert.Equal(0, await CountAsync("collect.servers", "server_id = 101 AND (connect_down_since IS NOT NULL OR last_connect_error IS NOT NULL OR next_connect_attempt IS NOT NULL)"));
        Assert.Equal(1, await CountAsync("collect.servers", "server_id = 104 AND last_connect_error LIKE 'Login failed%' AND connect_down_since IS NOT NULL AND next_connect_attempt IS NOT NULL"));
    }

    private static string RepoRoot([CallerFilePath] string thisFile = "")
    {
        var dir = Path.GetDirectoryName(thisFile)!;
        while (dir is not null && !Directory.Exists(Path.Combine(dir, "tools", "ui-smoke")))
        {
            dir = Path.GetDirectoryName(dir);
        }

        return dir ?? throw new InvalidOperationException("repo root not found from " + thisFile);
    }
}
