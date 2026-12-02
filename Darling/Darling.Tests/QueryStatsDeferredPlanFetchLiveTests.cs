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
using Microsoft.Data.SqlClient;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5158 end to end: <c>query_stats</c> with the deferred plan fetch, a real SQL Server as the monitored target
/// and a real PostgreSQL as the store (gated on DARLING_TEST_PG and DARLING_TEST_SQL, with the optional
/// DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD).
///
/// <para>Each test seeds its own scratch database with a few stored procedures, executes each so a full plan is
/// cached, and restricts the collector to that database (every other database is excluded), so the plan counts
/// below are exactly the scratch plans. Plans are counted by the run's <c>plans_rendered</c> measurement, the
/// number of plans the host rendered on the target.</para>
/// </summary>
[Collection("live-postgres")]
[Trait("LiveSql", "leg")]
public sealed class QueryStatsDeferredPlanFetchLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG and DARLING_TEST_SQL to run the deferred plan fetch end-to-end tests.";

    /// <summary>Three procedures with a few statements each, so a run has several plan identities.</summary>
    private const string SeedProcedures = @"
CREATE PROCEDURE dbo.pm_a AS BEGIN SELECT COUNT_BIG(*) AS a1 FROM sys.objects; SELECT COUNT_BIG(*) AS a2 FROM sys.columns; END;
GO
CREATE PROCEDURE dbo.pm_b AS BEGIN SELECT COUNT_BIG(*) AS b1 FROM sys.indexes; END;
GO
CREATE PROCEDURE dbo.pm_c AS BEGIN SELECT COUNT_BIG(*) AS c1 FROM sys.types; END;";

    private static (string Pg, string SqlHost, string? SqlUser, string? SqlPassword) Env()
    {
        var pg = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        var sql = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        Assert.SkipWhen(string.IsNullOrEmpty(pg) || string.IsNullOrEmpty(sql), SkipReason);
        return (pg!, sql!, Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER"), Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD"));
    }

    private sealed class Rig : IAsyncDisposable
    {
        public required NpgsqlDataSource Store { get; init; }
        public required ServerRuntime Server { get; init; }
        public required string Database { get; init; }
        public required string PgConnectionString { get; init; }

        public async ValueTask DisposeAsync() => await Store.DisposeAsync();
    }

    private static async Task<Rig> StartAsync(string name, int wideUnions, CancellationToken ct)
    {
        var (pg, sqlHost, user, password) = Env();
        var database = "pm5158_" + Guid.NewGuid().ToString("N")[..10];

        await using (var admin = new SqlConnection(Connect(sqlHost, user, password, "master")))
        {
            await admin.OpenAsync(ct);
            await Exec(admin, "CREATE DATABASE [" + database + "];", ct);
        }

        await using (var seed = new SqlConnection(Connect(sqlHost, user, password, database)))
        {
            await seed.OpenAsync(ct);
            foreach (var batch in SeedProcedures.Split("GO", StringSplitOptions.RemoveEmptyEntries))
            {
                await Exec(seed, batch, ct);
            }

            if (wideUnions > 0)
            {
                var wide = new System.Text.StringBuilder("CREATE PROCEDURE dbo.pm_wide AS SELECT 1 AS x");
                for (var i = 0; i < wideUnions; i++)
                {
                    wide.Append(" UNION ALL SELECT TOP (1) object_id FROM sys.objects WHERE object_id = ").Append(i);
                }

                await Exec(seed, wide.ToString(), ct);
            }

            await ExecuteProceduresAsync(seed, wideUnions > 0, ct);
        }

        var others = new List<string>();
        await using (var list = new SqlConnection(Connect(sqlHost, user, password, "master")))
        {
            await list.OpenAsync(ct);
            using var command = new SqlCommand("SELECT name FROM sys.databases WHERE name <> @d", list);
            command.Parameters.AddWithValue("@d", database);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                others.Add(reader.GetString(0));
            }
        }

        var config = new MonitoredServer
        {
            Name = name + "-" + Guid.NewGuid().ToString("N")[..6],
            Host = sqlHost,
            Auth = string.IsNullOrEmpty(user) ? "integrated" : "sql",
            Username = user,
            Password = password,
            TrustServerCertificate = true,
            ExcludedDatabases = others,
        };

        var store = NpgsqlDataSource.Create(pg);
        await using (var migrate = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        return new Rig
        {
            Store = store,
            Server = await DarlingServerConnector.ConnectAsync(config, null, ct),
            Database = database,
            PgConnectionString = pg,
        };
    }

    private static string Connect(string host, string? user, string? password, string database)
    {
        var builder = new SqlConnectionStringBuilder
        {
            DataSource = host,
            InitialCatalog = database,
            TrustServerCertificate = true,
            Encrypt = SqlConnectionEncryptOption.Optional,
            ConnectTimeout = 15,
        };
        if (string.IsNullOrEmpty(user))
        {
            builder.IntegratedSecurity = true;
        }
        else
        {
            builder.UserID = user;
            builder.Password = password;
        }

        return builder.ConnectionString;
    }

    private static async Task Exec(SqlConnection connection, string sql, CancellationToken ct)
    {
        using var command = new SqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Executes each procedure twice, so each caches a full compiled plan rather than an ad hoc stub.</summary>
    private static async Task ExecuteProceduresAsync(SqlConnection connection, bool includeWide, CancellationToken ct, string? only = null)
    {
        var names = new List<string> { "pm_a", "pm_b", "pm_c" };
        if (includeWide)
        {
            names.Add("pm_wide");
        }

        foreach (var name in names.Where(n => only is null || n == only))
        {
            for (var i = 0; i < 2; i++)
            {
                using var command = new SqlCommand("EXEC dbo." + name, connection) { CommandTimeout = 120 };
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct)) { }
            }
        }
    }

    /// <summary>Drops the scratch database on the monitored side. A drop failure surfaces only when the body succeeded.</summary>
    private static async Task DropScratchDatabaseAsync(Rig rig, bool bodySucceeded)
    {
        try
        {
            var (_, sqlHost, user, password) = Env();
            await using var admin = new SqlConnection(Connect(sqlHost, user, password, "master"));
            await admin.OpenAsync(CancellationToken.None);
            await Exec(admin, "IF DB_ID(N'" + rig.Database + "') IS NOT NULL BEGIN ALTER DATABASE [" + rig.Database
                + "] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [" + rig.Database + "]; END;", CancellationToken.None);
        }
        catch when (!bodySucceeded)
        {
        }
    }

    private static async Task DeleteStoredRowsAsync(NpgsqlConnection cleanup, int serverId, CancellationToken cleanupCt)
    {
        using var command = new NpgsqlCommand("DELETE FROM query_stats WHERE server_id = $1", cleanup);
        command.Parameters.AddWithValue(serverId);
        await command.ExecuteNonQueryAsync(cleanupCt);
    }

    /// <summary>The run's plans_rendered measurement, or -1 when the run did not defer its fetch (it renders inline).</summary>
    private static long Rendered(CollectorRunResult result, string label = "plans_rendered") =>
        result.Measurements.Any(m => m.Label == label) ? result.Measurements.First(m => m.Label == label).Value : -1;

    private static DarlingCollectorRunner NewRunner(NpgsqlDataSource store, bool deferred) =>
        new(store, new CollectorDeltaCalculator(), null, capturePlans: () => true, queryStatsDeferredPlanFetch: () => deferred);

    /// <summary>The scratch database's stored rows for this run set: digest, reachable plan through v_query_stats, size.</summary>
    private static async Task<List<StoredRow>> StoredAsync(Rig rig, CancellationToken ct)
    {
        await using var connection = await rig.Store.OpenConnectionAsync(ct);
        using var command = new NpgsqlCommand(
            "SELECT host_object_name, query_plan_digest IS NOT NULL, "
            + "(COALESCE(query_plan_xml, '') <> '' OR query_plan_gz IS NOT NULL), query_plan_xml_bytes, collection_time, query_plan_digest::text "
            + "FROM v_query_stats WHERE server_id = $1 AND database_name = $2 AND host_object_name LIKE '%.pm\\_%' ORDER BY collection_time, host_object_name", connection);
        command.Parameters.AddWithValue(rig.Server.ServerId);
        command.Parameters.AddWithValue(rig.Database);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<StoredRow>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new StoredRow(
                reader.IsDBNull(0) ? null : reader.GetString(0), reader.GetBoolean(1), reader.GetBoolean(2),
                reader.IsDBNull(3) ? null : reader.GetInt64(3), reader.GetDateTime(4), reader.IsDBNull(5) ? null : reader.GetString(5)));
        }

        return rows;
    }

    private sealed record StoredRow(string? Object, bool HasDigest, bool PlanResolves, long? Bytes, DateTime CollectedAt, string? Digest);

    /// <summary>The digests one run stored for a procedure's statements, in a fixed order.</summary>
    private static List<string?> DigestsOf(IEnumerable<StoredRow> run, string procedure) =>
        run.Where(r => r.Object is not null && r.Object.EndsWith(procedure, StringComparison.Ordinal)).Select(r => r.Digest).OrderBy(d => d, StringComparer.Ordinal).ToList();

    /// <summary>
    /// One cached statement plan of a procedure as the server reports it: the identity the collector keys a plan by (plan handle, both statement offsets, creation time
    /// and plan generation number) and the shape it is stored under (the two hashes, at the statement's offset).
    /// </summary>
    private sealed record ServerStatementPlan(string PlanHandle, int StartOffset, int EndOffset, DateTime CreationTime, long PlanGenerationNum, string QueryHash, string QueryPlanHash)
    {
        public (string, int, int, DateTime, long) Identity => (PlanHandle, StartOffset, EndOffset, CreationTime, PlanGenerationNum);

        public (int, string, string) Shape => (StartOffset, QueryHash, QueryPlanHash);
    }

    /// <summary>
    /// The cached statement plans of one procedure of the scratch database. The read runs in master: the collector reads the statements cached under
    /// the scratch database's context, and a probe cached there would be one more new statement for it to fetch.
    /// </summary>
    private static async Task<List<ServerStatementPlan>> ProcedurePlansAsync(string database, string procedure, CancellationToken ct)
    {
        var (_, sqlHost, user, password) = Env();
        await using var probe = new SqlConnection(Connect(sqlHost, user, password, "master"));
        await probe.OpenAsync(ct);
        using var command = new SqlCommand(
            "SELECT CONVERT(varchar(130), qs.plan_handle, 1), qs.statement_start_offset, qs.statement_end_offset, qs.creation_time, qs.plan_generation_num, "
            + "CONVERT(varchar(34), qs.query_hash, 1), CONVERT(varchar(34), qs.query_plan_hash, 1) "
            + "FROM sys.dm_exec_query_stats AS qs CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) AS st "
            + "WHERE st.dbid = DB_ID(@database) AND st.objectid = OBJECT_ID(QUOTENAME(@database) + N'.' + @procedure) ORDER BY qs.statement_start_offset", probe);
        command.Parameters.AddWithValue("@database", database);
        command.Parameters.AddWithValue("@procedure", procedure);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var plans = new List<ServerStatementPlan>();
        while (await reader.ReadAsync(ct))
        {
            plans.Add(new ServerStatementPlan(
                reader.GetString(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetDateTime(3), reader.GetInt64(4), reader.GetString(5), reader.GetString(6)));
        }

        return plans;
    }

    [Fact]
    public async Task RunTwo_RendersNothing_AndItsRowsStillResolveTheirPlans()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync("pm5158-two", wideUnions: 0, ct);
        var ok = false;
        try
        {
            var runner = NewRunner(rig.Store, deferred: true);

            var first = await runner.RunAsync(QueryStatsCollector.Instance, rig.Server, ct);
            Assert.True(first.Rows >= 4, "three procedures, four statements, one row each");
            Assert.True(Rendered(first) >= 4, "a cold cache renders every plan");
            Assert.True(Rendered(first, "plan_fetch_ms") > 0, "a run with misses times its fetch (#5158 review finding 1)");

            var second = await runner.RunAsync(QueryStatsCollector.Instance, rig.Server, ct);
            Assert.True(second.Rows >= 4);

            /* The point of the change: nothing rendered the second time. With the knob off the run renders inline
               and carries no plans_rendered measurement at all. */
            Assert.Equal(0, Rendered(second));
            Assert.Equal(0, Rendered(second, "plans_rendered_bytes"));
            /* Rows the server returns no plan for stay misses (nothing to cache), so run two can still time a fetch that
               rendered nothing; the no-miss zero is pinned in PlanDigestCacheTests. */
            Assert.True(Rendered(second, "plan_fetch_ms") >= 0, "the fetch time is always recorded on a deferred run");

            var stored = await StoredAsync(rig, ct);
            Assert.Equal(8, stored.Count); /* the three procedures hold four statements, collected twice */
            Assert.All(stored, row =>
            {
                Assert.True(row.HasDigest, "every row, reused or rendered, carries the plan digest");
                Assert.True(row.PlanResolves, "and resolves its plan through v_query_stats");
                Assert.True(row.Bytes > 0, "reused rows keep the measured plan size");
            });
            ok = true;
        }
        finally
        {
            await DropScratchDatabaseAsync(rig, ok);
            await LiveStoreCleanup.RunAsync(rig.PgConnectionString, ok, async (cleanup, cleanupCt) =>
                await DeleteStoredRowsAsync(cleanup, rig.Server.ServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task WithTheKnobOff_EveryRunRendersInline_AndNothingIsDeferred()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync("pm5158-off", wideUnions: 0, ct);
        var ok = false;
        try
        {
            var runner = NewRunner(rig.Store, deferred: false);
            var first = await runner.RunAsync(QueryStatsCollector.Instance, rig.Server, ct);
            var second = await runner.RunAsync(QueryStatsCollector.Instance, rig.Server, ct);

            Assert.Equal(-1, Rendered(first));
            Assert.Equal(-1, Rendered(first, "plan_fetch_ms"));
            Assert.Equal(-1, Rendered(second));
            var stored = await StoredAsync(rig, ct);
            Assert.Equal(8, stored.Count); /* the three procedures hold four statements, collected twice */
            Assert.All(stored, row => Assert.True(row.PlanResolves, "inline capture stores every row's plan"));
            ok = true;
        }
        finally
        {
            await DropScratchDatabaseAsync(rig, ok);
            await LiveStoreCleanup.RunAsync(rig.PgConnectionString, ok, async (cleanup, cleanupCt) =>
                await DeleteStoredRowsAsync(cleanup, rig.Server.ServerId, cleanupCt));
        }
    }

    /// <summary>
    /// A recompile gives each statement of the procedure a new plan identity (a new creation time and plan generation number, with the plan handle kept or
    /// replaced), and a statement whose plan operators do not change keeps its shape (query_hash and query_plan_hash). One plan is stored per shape (#8994): the new identity links to the plan the host
    /// already stored and nothing is rendered, and every row of the run still resolves its plan, the stored one. A changed shape is fetched, which
    /// QueryStatsPlanShapeReuseTests.ANewPlanShape_ForAStatementAlreadyStored_IsStillFetchedAndStored pins.
    /// </summary>
    [Fact]
    public async Task SpRecompile_GivesANewIdentityOfTheSameShape_WhichLinksTheStoredPlan_AndRendersNothing()
    {
        var ct = TestContext.Current.CancellationToken;
        var (_, sqlHost, user, password) = Env();
        await using var rig = await StartAsync("pm5158-recomp", wideUnions: 0, ct);
        var ok = false;
        try
        {
            var runner = NewRunner(rig.Store, deferred: true);
            var first = await runner.RunAsync(QueryStatsCollector.Instance, rig.Server, ct);
            var second = await runner.RunAsync(QueryStatsCollector.Instance, rig.Server, ct);
            Assert.True(first.Rows >= 4);
            Assert.Equal(0, Rendered(second));

            List<ServerStatementPlan> planned, recompiled;
            await using (var target = new SqlConnection(Connect(sqlHost, user, password, rig.Database)))
            {
                await target.OpenAsync(ct);
                planned = await ProcedurePlansAsync(rig.Database, "dbo.pm_a", ct);
                await Exec(target, "EXEC sys.sp_recompile N'dbo.pm_a';", ct);
                await ExecuteProceduresAsync(target, includeWide: false, ct, only: "pm_a");
                recompiled = await ProcedurePlansAsync(rig.Database, "dbo.pm_a", ct);
            }

            /* The premise: pm_a has two statements, and the recompile gave each a new identity (the plan handle may stay; the creation time and the
               generation number move) of the shape it had. */
            Assert.Equal(2, planned.Count);
            Assert.Equal(2, recompiled.Count);
            Assert.Empty(planned.Select(p => p.Identity).Intersect(recompiled.Select(p => p.Identity)));
            Assert.Equal(planned.Select(p => p.Shape), recompiled.Select(p => p.Shape));

            var third = await runner.RunAsync(QueryStatsCollector.Instance, rig.Server, ct);

            /* pm_a's two identities are new and their shapes are stored, so they link to the stored plans; pm_b and pm_c are unchanged. */
            Assert.Equal(0, Rendered(third));
            Assert.Equal(0, Rendered(third, "plans_rendered_bytes"));

            var stored = await StoredAsync(rig, ct);
            var runs = stored.GroupBy(r => r.CollectedAt).OrderBy(g => g.Key).Select(g => g.ToList()).ToList();
            Assert.Equal(3, runs.Count);
            Assert.All(runs[2], row => Assert.True(row.HasDigest && row.PlanResolves));
            Assert.Equal(DigestsOf(runs[1], "pm_a"), DigestsOf(runs[2], "pm_a"));
            ok = true;
        }
        finally
        {
            await DropScratchDatabaseAsync(rig, ok);
            await LiveStoreCleanup.RunAsync(rig.PgConnectionString, ok, async (cleanup, cleanupCt) =>
                await DeleteStoredRowsAsync(cleanup, rig.Server.ServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task AHandleThatAgesOutBetweenThePhases_ShipsNoPlanAndNoSize_WithoutFailingTheRun()
    {
        var ct = TestContext.Current.CancellationToken;
        var (_, sqlHost, user, password) = Env();
        await using var rig = await StartAsync("pm5158-aged", wideUnions: 0, ct);
        var ok = false;
        try
        {
            var runner = NewRunner(rig.Store, deferred: true);
            runner.BetweenPlanPhasesForTests = async token =>
            {
                await using var target = new SqlConnection(Connect(sqlHost, user, password, rig.Database));
                await target.OpenAsync(token);
                using var find = new SqlCommand(
                    "SELECT CONVERT(varchar(130), plan_handle, 1) FROM sys.dm_exec_procedure_stats WHERE database_id = DB_ID() AND object_id = OBJECT_ID(N'dbo.pm_b')", target);
                var handle = (string)(await find.ExecuteScalarAsync(token))!;
                await Exec(target, "DBCC FREEPROCCACHE(" + handle + ");", token);
            };

            var result = await runner.RunAsync(QueryStatsCollector.Instance, rig.Server, ct);
            Assert.True(result.Rows >= 4);

            var stored = await StoredAsync(rig, ct);
            var aged = stored.Where(r => r.Object is not null && r.Object.EndsWith("pm_b", StringComparison.Ordinal)).ToList();
            Assert.NotEmpty(aged);

            /* Today's aged-out pairing: no plan and no size. And nothing was cached for it. */
            Assert.All(aged, row =>
            {
                Assert.False(row.HasDigest);
                Assert.False(row.PlanResolves);
                Assert.Null(row.Bytes);
            });
            Assert.All(stored.Except(aged), row => Assert.True(row.HasDigest && row.PlanResolves));
            ok = true;
        }
        finally
        {
            await DropScratchDatabaseAsync(rig, ok);
            await LiveStoreCleanup.RunAsync(rig.PgConnectionString, ok, async (cleanup, cleanupCt) =>
                await DeleteStoredRowsAsync(cleanup, rig.Server.ServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task AnOverCapPlan_KeepsItsBytesWithANullPlan_AndIsNotRenderedAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync("pm5158-wide", wideUnions: 400, ct);
        var ok = false;
        try
        {
            var runner = NewRunner(rig.Store, deferred: true);
            var first = await runner.RunAsync(QueryStatsCollector.Instance, rig.Server, ct);
            Assert.True(Rendered(first, "plans_rendered_bytes") > QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes,
                "the first sighting renders the wide plan once");

            var second = await runner.RunAsync(QueryStatsCollector.Instance, rig.Server, ct);
            Assert.Equal(0, Rendered(second));
            Assert.Equal(0, Rendered(second, "plans_rendered_bytes"));

            var stored = await StoredAsync(rig, ct);
            var wide = stored.Where(r => r.Object is not null && r.Object.EndsWith("pm_wide", StringComparison.Ordinal)).ToList();
            Assert.Equal(2, wide.Count);
            Assert.All(wide, row =>
            {
                Assert.False(row.HasDigest, "an over-cap plan stores no plan");
                Assert.True(row.Bytes > QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes, "but keeps the measured size, run 2 included");
            });
            ok = true;
        }
        finally
        {
            await DropScratchDatabaseAsync(rig, ok);
            await LiveStoreCleanup.RunAsync(rig.PgConnectionString, ok, async (cleanup, cleanupCt) =>
                await DeleteStoredRowsAsync(cleanup, rig.Server.ServerId, cleanupCt));
        }
    }
}
