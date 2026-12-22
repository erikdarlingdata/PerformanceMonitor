/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #2219: PostgreSQL statement text, stored once per <c>(server_id, queryid)</c>.
///
/// <para><b>The gap.</b> <c>pg_statement_stats</c> identifies queries by <c>queryid</c> and stores no text —
/// <c>aurora_stat_statements</c>'s <c>showtext</c> is a real per-collection cost and normalized text is highly
/// repetitive. But <c>queryid</c> is NOT stable across a major version upgrade, so afterwards the stored history
/// joins to nothing readable: a list of integers that used to be your slowest queries, and unrecoverable, because
/// the live view no longer holds the old ids and anything else on the instance may have reset
/// <c>pg_stat_statements</c> out from under us.</para>
///
/// <para><b>Why inline text rather than the <c>query_text_dim</c> digest V64's comment promised.</b> The dimension
/// route is blocked and expensive to unblock — V38 is generated from <c>PayloadDimensions.All</c>, so registering
/// the fact table makes V38 <c>ALTER</c> a table it has not created yet, and it would break V64's own ladder diff.
/// More importantly the dimension needs the liveness interlock <see cref="QueryStorePlanMap"/> documents at
/// length, whose failure mode is SILENTLY missing text. Inline cannot dangle. The cost is cross-server dedup, a
/// few hundred MB on the measured fleet against a store whose Query Store plan XML alone was 43 GB.</para>
/// </summary>
public sealed class PgStatementTextTests
{
    /// <summary>
    /// The rung and the helper's own DDL must agree, or a fresh store and an upgraded one get different tables —
    /// the same discipline the ladder diff enforces for collector tables, applied by hand here because a
    /// non-collector table is outside that generator.
    /// </summary>
    [Fact]
    public void TheRungMatchesTheHelpersCreateTableSql()
    {
        var rung = PgMigrations.Scripts.Single(s => s.Version == 73);

        Assert.Equal("pg-statement-text", rung.Name);
        Assert.Equal(Normalize(PgStatementText.CreateTableSql), Normalize(rung.Sql));
    }

    /// <summary>
    /// The table is keyed on <c>(server_id, queryid)</c> — one row per statement per server, which is what makes
    /// "stored once" true and the upsert idempotent. Without the primary key the upsert has nothing to conflict
    /// on and every refresh would append a copy, which is precisely the per-snapshot duplication being avoided.
    /// </summary>
    [Fact]
    public void TheTableIsKeyedOnServerAndQueryId()
    {
        Assert.Contains("PRIMARY KEY (server_id, queryid)", PgStatementText.CreateTableSql, StringComparison.Ordinal);
        Assert.Contains("ON CONFLICT (server_id, queryid)", PgStatementText.UpsertSql, StringComparison.Ordinal);
        /* Pruned on last_seen, so it needs the index the prune scans. */
        Assert.Contains("idx_pg_statement_text_last_seen", PgStatementText.CreateTableSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// <c>first_seen</c> is PRESERVED on conflict and <c>query_text</c> is advanced.
    ///
    /// <para>That asymmetry is the point: <c>first_seen</c> records when this statement shape was first seen on
    /// this server, which is the one fact that survives a major-version re-key and cannot be reconstructed
    /// afterwards — overwriting it would quietly turn every row's age into "since the last refresh". The text, by
    /// contrast, should track what the server says now.</para>
    /// </summary>
    [Fact]
    public void TheUpsertKeepsFirstSeenAndAdvancesTheText()
    {
        var setClause = PgStatementText.UpsertSql[PgStatementText.UpsertSql.IndexOf("DO UPDATE SET", StringComparison.Ordinal)..];

        Assert.Contains("query_text = EXCLUDED.query_text", setClause, StringComparison.Ordinal);
        Assert.Contains("last_seen = EXCLUDED.last_seen", setClause, StringComparison.Ordinal);
        Assert.DoesNotContain("first_seen = EXCLUDED", setClause, StringComparison.Ordinal);
    }

    /// <summary>
    /// The upsert is ORDERED by the conflict key. Concurrent batch upserts that take row locks in different
    /// relative orders deadlock (#1801), and this runs per server across a fleet — the same reason
    /// <see cref="QueryStorePlanMap.UpsertSql"/> carries its ORDER BY. Cheap to keep, expensive to rediscover.
    /// </summary>
    [Fact]
    public void TheUpsertIsOrderedByTheConflictKey()
    {
        var beforeConflict = PgStatementText.UpsertSql[..PgStatementText.UpsertSql.IndexOf("ON CONFLICT", StringComparison.Ordinal)];
        Assert.Contains("ORDER BY server_id, queryid", beforeConflict, StringComparison.Ordinal);
    }

    /// <summary>
    /// The fetch asks for text (<c>showtext = true</c>) — which is the entire reason it is a separate query from
    /// <c>pg_statement_stats</c>', which passes <c>false</c> every minute and must keep doing so.
    ///
    /// <para>Capped and ordered by total execution time, so a catalog larger than the cap keeps the text for the
    /// queries anyone would look at rather than an arbitrary slice; and parameterized rather than a hardcoded
    /// LIMIT, which the repo has had to correct once before.</para>
    ///
    /// <para>#2786: the ranking moved OUT to the deduplicating wrapper and is asserted there. It is pinned as
    /// an ordering against the cap rather than as a literal clause, because that is the property being
    /// protected — rank, then truncate — and the previous literal broke on a rewrite that preserved it.</para>
    /// </summary>
    [Fact]
    public void TheFetchAsksForTextAndIsBoundedByRank()
    {
        Assert.Contains("aurora_stat_statements(true)", PgStatementText.FetchSql, StringComparison.Ordinal);

        var rank = PgStatementText.FetchSql.IndexOf("ORDER BY d.total_exec_time DESC", StringComparison.Ordinal);
        var cap = PgStatementText.FetchSql.IndexOf("LIMIT $1", StringComparison.Ordinal);

        Assert.True(rank >= 0, "the fetch must still rank by total execution time, or the cap keeps an arbitrary slice.");
        Assert.True(cap > rank, "the cap must be applied AFTER the ranking.");

        /* Every output column aliased, per the house rule — an unaliased expression comes back named after the
           function and the query stops being debuggable in psql. */
        Assert.Contains("AS queryid", PgStatementText.FetchSql, StringComparison.Ordinal);
        Assert.Contains("AS query_text", PgStatementText.FetchSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Due-ness is asked of the STORE, not remembered in the service — so a restart cannot re-fetch the fleet and
    /// two hosts writing one store cannot disagree about when text was last written. <c>COALESCE(..., TRUE)</c> is
    /// what makes a server with no rows yet due rather than never due.
    /// </summary>
    [Fact]
    public void DuenessComesFromTheStoreAndAFirstFetchIsDue()
    {
        Assert.Contains("max(last_seen)", PgStatementText.IsDueSql, StringComparison.Ordinal);
        Assert.Contains("WHERE server_id = $1", PgStatementText.IsDueSql, StringComparison.Ordinal);
        Assert.Contains("COALESCE(", PgStatementText.IsDueSql, StringComparison.Ordinal);
        Assert.Contains("TRUE)", PgStatementText.IsDueSql, StringComparison.Ordinal);
        /* The caller's clock, not the store's — the same value stamps the rows, so the cadence cannot drift
           against its own timestamps. */
        Assert.Contains("$2::timestamp", PgStatementText.IsDueSql, StringComparison.Ordinal);
        Assert.DoesNotContain("now()", PgStatementText.IsDueSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The prune margin makes text OUTLIVE the statistics that reference it, which is the opposite direction from
    /// the plan map's — and the asymmetry is the reason. Text kept past its facts is a few dead bytes; facts kept
    /// past their text is a top-queries answer that reads as a list of integers, the exact failure this table
    /// exists to fix.
    /// </summary>
    [Fact]
    public void ThePruneMarginKeepsTextAliveLongerThanItsFacts()
    {
        Assert.True(PgStatementText.PruneMarginDays > 0);

        var sql = PgStatementText.PruneSql(7);
        Assert.Contains("DELETE FROM collect.pg_statement_text", sql, StringComparison.Ordinal);
        Assert.Contains("last_seen < $1", sql, StringComparison.Ordinal);
        /* Time-sliced like every sibling purge, so one sweep cannot take an unbounded lock. */
        Assert.Contains("INTERVAL '7 days'", sql, StringComparison.Ordinal);
        /* Timestamp-driven, never an anti-join against the fact table — that is the cost this shape avoids. */
        Assert.DoesNotContain("pg_statement_stats", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// <see cref="PgStatementText.Naive"/> strips the Kind without shifting the value. The #1969 trap is silent:
    /// Npgsql infers <c>timestamptz</c> from a Utc Kind, PostgreSQL converts into the session zone on the way into
    /// a naive column, and <c>last_seen</c> lands at the wrong hour — ageing text out ahead of the facts that
    /// reference it, which is this design's own failure mode arrived at through a timezone.
    /// </summary>
    [Fact]
    public void NaiveStripsTheKindWithoutShiftingTheValue()
    {
        var utc = new DateTime(2026, 8, 15, 4, 30, 0, DateTimeKind.Utc);
        var naive = PgStatementText.Naive(utc);

        Assert.Equal(DateTimeKind.Unspecified, naive.Kind);
        Assert.Equal(utc.Ticks, naive.Ticks);
    }

    /// <summary>
    /// The reader joins the text on <c>(server_id, queryid)</c> and LEFT joins it, so a statement whose text has
    /// not been captured yet still ranks — it simply reads as null. An inner join would silently drop exactly the
    /// newest and most interesting statements.
    /// </summary>
    [Fact]
    public void TheReaderLeftJoinsTheTextSoUncapturedStatementsStillRank()
    {
        var sql = DarlingPgStatementReader.PgTopQueriesSql;

        Assert.Contains("LEFT JOIN collect.pg_statement_text", sql, StringComparison.Ordinal);
        Assert.Contains("t.server_id = $1", sql, StringComparison.Ordinal);
        Assert.Contains("t.queryid = differenced.queryid", sql, StringComparison.Ordinal);
        /* #8054: the text column itself is read once per returned row, onto the ranked page; which rows carry text and
           which read null is pinned by DarlingPgTopQueriesLiveTests against a real store. */
        /* #2554: qualified, because THIS join is what made it ambiguous. */
        Assert.Contains("GROUP BY differenced.queryid, database_id", sql, StringComparison.Ordinal);
    }

    /* #1776 own-store: this fact mints its own scratch database through ScratchPostgres and never touches
       another test's store. */
    /// <summary>
    /// The text refresh rides the statement-stats collector's success (the worker's own run), fetches on its own cadence
    /// rather than on every run, and a fetch that fails leaves the run alone: losing text is a degraded read, losing a
    /// collection is lost data.
    /// </summary>
    [Fact]
    public async Task TheStatsCollectorsRun_FetchesStatementTextOnItsCadence_AndAFailedFetchCostsNothing()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the statement text refresh test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        try
        {
            await using var probe = new NpgsqlCommand(
                "CREATE EXTENSION IF NOT EXISTS pg_stat_statements; SELECT count(*) FROM pg_stat_statements", connection);
            await probe.ExecuteScalarAsync(ct);
        }
        catch (PostgresException ex)
        {
            Assert.Skip("pg_stat_statements is not available on this server: " + ex.Message);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
            new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(),
            new ReadLatencyAccumulator())
        {
            StoreForTests = postgres,
        };
        worker.DispatchOverrideForTests = (_, _, _) =>
            Task.FromResult(new CollectorRunResult(0, 0, 0, Array.Empty<CollectorMeasurement>()));
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var runOne = typeof(DarlingWorker).GetMethod("RunOneAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;

        Task<int> RunStats(int serverId, string targetConnectionString)
        {
            var runtime = new ServerRuntime
            {
                Config = new MonitoredServer { Name = "text-refresh", Host = "text-refresh", Engine = "postgres" },
                ConnectionString = targetConnectionString,
                Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = connection.PostgreSqlVersion.Major },
                StorageName = "text-refresh",
                ServerId = serverId,
            };
            var server = new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime };
            return (Task<int>)runOne.Invoke(worker, new object?[]
            {
                server, runner, PgStatementStatsCollector.Instance.Name, null, ct, false, null, null, null,
            })!;
        }

        async Task<long> CountAsync(string sql)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            return Convert.ToInt64(await command.ExecuteScalarAsync(ct));
        }

        await RunStats(-512, scratch.ConnectionString);
        await RunStats(-512, scratch.ConnectionString);

        Assert.True(await CountAsync("SELECT count(*) FROM collect.pg_statement_text WHERE server_id = -512") > 0, "no statement text was stored");
        Assert.Equal(1L, await CountAsync(
            "SELECT count(*) FROM collect.collection_log WHERE server_id = -512 AND collector_name = 'pg_statement_text' AND status = 'SUCCESS'"));

        /* A target that cannot be reached: the run still returns. */
        await RunStats(-513, "Host=127.0.0.1;Port=1;Username=nobody;Password=nobody;Database=nothing;Timeout=3");
    }

    private static string Normalize(string sql) => string.Join(" ", sql.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries));
}
