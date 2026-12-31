/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13195: Google Cloud SQL and AlloyDB for PostgreSQL are recognised at connect, and the reads that cannot work there do not run.</summary>
[Collection("live-postgres")]
public sealed class GooglePostgresTargetTests
{
    /// <summary>A connect to a server that defines Google's setting gives that kind, and a plain server stays stock PostgreSQL.</summary>
    [Theory]
    [InlineData("cloudsql.supported_extensions", "cloudsql-postgres")]
    [InlineData("alloydb.supported_extensions", "alloydb-postgres")]
    [InlineData(null, "postgres")]
    public async Task Connect_GivesTheKindOfTheSettingTheServerDefines(string? setting, string expectedKind)
    {
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(admin), "Set DARLING_TEST_PG to a Postgres connection string to run the Google probe test.");

        var ct = TestContext.Current.CancellationToken;
        /* Unpooled: PostgreSQL resets a custom setting to an empty string and not to NULL, so a reused session would still look like Google's. */
        await using var connection = new NpgsqlConnection(ScratchPostgres.UnpooledAdminConnectionString(admin!));
        await connection.OpenAsync(ct);
        if (setting is not null)
        {
            await using var set = new NpgsqlCommand($"SET {setting} = 'pg_cron'", connection);
            await set.ExecuteNonQueryAsync(ct);
        }

        var (isCloudSql, isAlloyDb) = await DarlingServerConnector.ProbeGooglePostgresAsync(connection, ct);
        var target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsCloudSqlPostgres = isCloudSql, IsAlloyDb = isAlloyDb };

        var kind = MonitoredEngineKind.For(target);
        Assert.Equal(expectedKind, kind);
        Assert.True(MonitoredEngineKind.IsPostgres(kind));
        Assert.Equal(setting is not null, MonitoredEngineKind.IsGooglePostgres(kind));
        Assert.All(CollectorEngineCapability.TargetsWithEngineKind(kind), t => Assert.Equal(kind, MonitoredEngineKind.For(t)));
        Assert.Equal(setting is null, CollectorEngineCapability.TargetsWithEngineKind(kind).Any(t => t.IsAwsRds));
    }

    /// <summary>
    /// The per-database list leaves out Google's databases and an invalid one (datconnlimit -2, an interrupted DROP DATABASE), and keeps the operator's. A temporary table stands in for the shared catalog, so
    /// no cluster-wide database is created and two runs cannot meet.
    /// </summary>
    [Fact]
    public async Task DatabaseList_LeavesOutGooglesDatabases()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await OpenAsync(ct);
        await ExecAsync(connection, "SET search_path TO pg_temp, pg_catalog", ct);
        await ExecAsync(connection, "CREATE TEMPORARY TABLE pg_database (datname name, datallowconn boolean, datistemplate boolean, datconnlimit integer)", ct);
        await ExecAsync(connection,
            "INSERT INTO pg_database SELECT n, true, false, CASE WHEN n = 'halfdropped' THEN -2 ELSE -1 END FROM unnest(ARRAY['appdb', 'postgres', 'halfdropped', 'cloudsqladmin', 'alloydbadmin', 'alloydbmetadata']) AS u(n)", ct);

        var (_, query) = PostgresTargetProvider.Instance.BuildDatabaseListPlan("Host=unused", null, null);
        var names = new List<string>();
        await using var command = new NpgsqlCommand(query.Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            names.Add(reader.GetString(0));
        }

        Assert.Equal(new[] { "appdb", "postgres" }, names);
    }

    /// <summary>The reads of an extension Google lacks do not run. The log readers and the reads of an extension it offers do.</summary>
    [Theory]
    [InlineData("pg_deadlocks", true, null)]
    [InlineData("pg_log_events", true, null)]
    [InlineData("pg_plan_capture", true, null)]
    [InlineData("pg_host_stats", false, "system_stats")]
    [InlineData("pg_kernel_stats", false, "pg_stat_kcache")]
    [InlineData("pg_wait_sampling", true, null)]
    public void Collectors_RunOnGoogleOnlyWhereTheyCan(string collector, bool runs, string? named)
    {
        foreach (var target in new[]
        {
            new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 17, PostgresVersionNum = 170005, IsCloudSqlPostgres = true },
            new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 17, PostgresVersionNum = 170005, IsAlloyDb = true },
        })
        {
            Assert.Equal(runs, CollectorCatalog.AppliesTo(CollectorCatalog.Find(collector)!, target));
            var message = CollectorEngineCapability.NotCollectedMessage("g", 0, MonitoredEngineKind.For(target), collector, AwsRdsKind.None);
            Assert.Equal(runs, message is null);
            Assert.Contains(named ?? string.Empty, message ?? string.Empty, StringComparison.Ordinal);
        }
    }

    /// <summary>Only Cloud SQL has a database flag that loads pg_qualstats, so AlloyDB gets a permanent gap and no setup step.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void PredicateStats_RunOnCloudSqlOnly(bool isAlloyDb)
    {
        var target = new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 17, PostgresVersionNum = 170005, IsCloudSqlPostgres = !isAlloyDb, IsAlloyDb = isAlloyDb,
        };

        Assert.Equal(!isAlloyDb, CollectorCatalog.AppliesTo(CollectorCatalog.Find("pg_predicate_stats")!, target));
        var message = CollectorEngineCapability.NotCollectedMessage("g", 0, MonitoredEngineKind.For(target), "pg_predicate_stats", AwsRdsKind.None);
        Assert.Equal(isAlloyDb, message is not null);
        Assert.DoesNotContain("pg_available_extensions", message ?? string.Empty, StringComparison.Ordinal);
    }

    /// <summary>An extension Google offers asks for the platform's own database flag, never for shared_preload_libraries.</summary>
    [Theory]
    [InlineData(false, "pg_predicate_stats", "pg_qualstats", "cloudsql.enable_pg_qualstats")]
    [InlineData(true, "pg_cron_job_runs", "pg_cron", "alloydb.enable_pg_cron")]
    public void MissingExtensionThatGoogleOffers_NamesTheDatabaseFlag(bool isAlloyDb, string collector, string extension, string flag)
    {
        var (status, text) = DarlingWorker.PostgresFaultOutcome(
            new PostgresException($"relation \"{extension}\" does not exist", "ERROR", "ERROR", "42P01"),
            collector, "appdb", isCloudSqlPostgres: !isAlloyDb, isAlloyDb: isAlloyDb);

        Assert.Equal(CollectorRuntimePrecondition.ExtensionMissingStatus, status);
        Assert.Contains(flag, text, StringComparison.Ordinal);
        Assert.Contains($"CREATE EXTENSION {extension}", text, StringComparison.Ordinal);
        Assert.DoesNotContain("shared_preload_libraries", text, StringComparison.Ordinal);
    }

    /// <summary>#13228: the log comes from Cloud Logging, so the log row needs only the resource name, and is never an engine limit.</summary>
    [Theory]
    [InlineData(null, false)]
    [InlineData(" ", false)]
    [InlineData("projects/my-project/instances/orders", true)]
    public async Task PlanCaptureReadiness_TheLogRowNeedsTheResourceName(string? name, bool met)
    {
        var (satisfied, observed, detail) = (await ReadinessAsync(name, []))["log_capture"];

        Assert.Equal(met, satisfied);
        Assert.False(DarlingPgPlanCaptureReadinessReader.IsEngineLimitRow("log_capture", satisfied, detail));
        Assert.Equal(!met, detail.Contains("googleResourceName", StringComparison.Ordinal));
        Assert.DoesNotContain("my-project", observed + detail, StringComparison.Ordinal);
    }

    /// <summary>#13228: the query id comes from the plan, so log_verbose and a computed id decide, never the prefix or csvlog.</summary>
    [Theory]
    [InlineData("on", "on", "auto_explain", true, null)]
    [InlineData("on", "auto", "auto_explain,pg_stat_statements", true, null)]
    [InlineData("on", "auto", "auto_explain", false, "compute_query_id")]
    [InlineData("on", "regress", "auto_explain,pg_stat_statements", false, "compute_query_id")]
    [InlineData("off", "on", "auto_explain", false, "auto_explain.log_verbose")]
    [InlineData("on", "on", "pg_stat_statements", false, "library_loaded")]
    public async Task PlanCaptureReadiness_AttributionIsJudgedByThePlansOwnQueryId(string verbose, string compute, string preload, bool met, string? step)
    {
        var facets = await ReadinessAsync("projects/my-project/instances/orders", new()
        {
            ["auto_explain.log_verbose"] = verbose, ["compute_query_id"] = compute, ["shared_preload_libraries"] = preload,
            ["session_preload_libraries"] = "", ["server_version_num"] = "170000", ["log_destination"] = "stderr,csvlog",
            ["log_line_prefix"] = "%m [%p]: [%l-1] db=%d,user=%u,host=%h ", ["auto_explain.log_format"] = "text",
        });
        var (satisfied, _, detail) = facets["plan_attribution"];

        Assert.Equal(met, satisfied);
        Assert.DoesNotContain("%Q", detail, StringComparison.Ordinal);
        Assert.DoesNotContain("csvlog", detail, StringComparison.Ordinal);
        Assert.Contains(step ?? "pg_stat_statements", detail, StringComparison.Ordinal);
        Assert.True(facets["log_line_prefix_readable"].Satisfied);
        Assert.False(facets["plan_text_setting"].Satisfied);
        Assert.All(facets.Values, f => Assert.DoesNotContain("ALTER SYSTEM SET", f.Detail, StringComparison.Ordinal));
    }

    /// <summary>#13371: the readiness detail for a library loaded per session reads through the statement filter (#4348).</summary>
    [Fact]
    public async Task PlanCaptureReadiness_ALibraryLoadedPerSession_IsNotNamedByTheStatementFilter()
    {
        var facets = await ReadinessAsync(null, new()
        {
            ["shared_preload_libraries"] = "pg_stat_statements", ["session_preload_libraries"] = "auto_explain",
        });
        var (satisfied, _, detail) = facets["library_loaded"];

        Assert.True(satisfied);
        Assert.Contains("session_preload_libraries", detail, StringComparison.Ordinal);
        Assert.Same(detail, PerformanceMonitor.Common.SensitiveStatements.Text(detail));
    }

    private static async Task<Dictionary<string, (bool Satisfied, string Observed, string Detail)>> ReadinessAsync(string? resourceName, Dictionary<string, string> settings)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await OpenAsync(ct);
        var text = PgPlanCaptureReadinessCollector.Instance.BuildQuery(Context(new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.PostgreSql, IsCloudSqlPostgres = true, GoogleResourceName = resourceName,
        })).Text;
        foreach (var (setting, value) in settings)
        {
            var read = $"current_setting('{setting}', true)";
            Assert.Contains(read, text, StringComparison.Ordinal);
            text = text.Replace(read, $"'{value}'::text", StringComparison.Ordinal);
        }

        await using var command = new NpgsqlCommand(text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var facets = new Dictionary<string, (bool, string, string)>();
        while (await reader.ReadAsync(ct))
        {
            facets[reader.GetString(0)] = (reader.GetBoolean(1), reader.GetString(2), reader.GetString(3));
        }

        return facets;
    }

    /// <summary>On AlloyDB the platform's own loopback sender is no standby. A real standby stays, by name or by address, and other engines keep every row.</summary>
    [Theory]
    [InlineData(true, "socket,standby,uploader-elsewhere")]
    [InlineData(false, "socket,standby,uploader-elsewhere,uploader-loopback")]
    public async Task ReplicationStats_LeavesOutAlloyDbsOwnSender(bool isAlloyDb, string expected)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await OpenAsync(ct);
        /* state carries the row's label, because two rows share the platform's application_name. */
        await ExecAsync(connection, @"
CREATE TEMPORARY TABLE fake_replication AS
SELECT v.app AS application_name, v.addr::inet AS client_addr, v.label AS state, 'async'::text AS sync_state, 0 AS sync_priority,
       '0/0'::pg_lsn AS sent_lsn, '0/0'::pg_lsn AS write_lsn, '0/0'::pg_lsn AS flush_lsn, '0/0'::pg_lsn AS replay_lsn,
       NULL::interval AS write_lag, NULL::interval AS flush_lag, NULL::interval AS replay_lag, now() AS backend_start
FROM (VALUES ('wal_uploader', '127.0.0.1', 'uploader-loopback'), ('wal_uploader', '192.0.2.7', 'uploader-elsewhere'),
             ('standby1', '127.0.0.1', 'standby'), ('wal_uploader', NULL, 'socket')) AS v(app, addr, label)", ct);

        var text = PgReplicationStatsCollector.Instance
            .BuildQuery(Context(new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 17, IsAlloyDb = isAlloyDb })).Text;
        Assert.Contains("pg_catalog.pg_stat_replication", text, StringComparison.Ordinal);

        var labels = new List<string>();
        await using var command = new NpgsqlCommand(text.Replace("pg_catalog.pg_stat_replication", "fake_replication", StringComparison.Ordinal), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            labels.Add(reader.GetString(2));
        }

        Assert.Equal(expected, string.Join(",", labels.OrderBy(l => l, StringComparer.Ordinal)));
    }

    private static CollectorContext Context(CollectorTargetInfo target) => new()
    {
        ServerId = 1,
        ServerName = "google-target",
        CollectionTime = new DateTime(2026, 12, 25, 1, 0, 0, DateTimeKind.Unspecified),
        Deltas = new CollectorDeltaCalculator(),
        Target = target,
    };

    /// <summary>Unpooled, so a temporary table or a setting never reaches another test.</summary>
    private static async Task<NpgsqlConnection> OpenAsync(CancellationToken ct)
    {
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(admin), "Set DARLING_TEST_PG to a Postgres connection string to run the live Google tests.");
        var connection = new NpgsqlConnection(ScratchPostgres.UnpooledAdminConnectionString(admin!));
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
