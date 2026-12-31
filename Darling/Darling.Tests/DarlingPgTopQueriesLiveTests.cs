/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// <c>get_pg_top_queries</c> EXECUTED against a real PostgreSQL (#2554), plus the wire shape of the id it
/// returns (#2548).
///
/// <para><b>Why this class had to exist at all.</b> Every other test on this read asserted against the SQL
/// STRING. Meanwhile the shipped query did not PARSE: #2219's <c>LEFT JOIN collect.pg_statement_text AS t</c>
/// put <c>t.queryid</c> in scope beside <c>differenced.queryid</c>, so the unqualified references became
/// ambiguous and PostgreSQL raised 42702 — a parse-time error, before a single row is examined. The read
/// therefore threw on EVERY call, on every engine including the Aurora one it exists for, from #2219 until
/// this fix, and a store with zero rows failed exactly the same way a full one did. Not one string assertion
/// could see it, and none did. **The deliverable here is the execution, not the assertions.**</para>
///
/// <para><b>The one-word fix would not have worked.</b> Qualifying only the <c>GROUP BY</c> — the obvious
/// repair, and the one the report proposed — still fails, on the select-list <c>queryid</c>, which is the
/// reference PostgreSQL actually names first. Measured before fixing, not guessed: both needed qualifying.
/// </para>
///
/// <para><b>And the capability gate on the THROW path.</b> The gate sat inside <c>if (rows.Count == 0)</c>,
/// so it could only speak when the query succeeded and returned nothing. On a target that excludes this
/// collector, a throw produced a raw SQL error where the sibling <c>get_pg_wait_stats</c> gives the honest
/// "does not run on that engine, and never will". (The excluded target used to be stock PostgreSQL; #2625
/// gave <c>pg_statement_stats</c> a vanilla <c>pg_stat_statements</c> path, so the gate is now exercised on
/// the DIALECT branch — a SQL Server target — and stock PostgreSQL joined Aurora as a capable engine whose
/// faults must still read as faults.) Guarding that is the awkward half of this class: once the ambiguity is fixed the read no
/// longer throws, so an assertion written against the ordinary empty path would pass with or WITHOUT the
/// catch-path fix and prove nothing. So the throw is INDUCED, deterministically and without touching shared
/// DDL, by seeding <c>delta_calls</c> at <c>bigint</c> extremes: <c>SUM()</c> over them widens to numeric and
/// the read's <c>CAST(... AS bigint)</c> overflows at runtime.</para>
///
/// <para><b>The discriminating half of that test is the Aurora case.</b> A "fix" that simply swallowed
/// exceptions into <c>not_collected</c> would satisfy the stock-PostgreSQL assertion perfectly. So the same
/// overflowing rows are asked for again as Aurora, where the collector CAN run, and the answer must still be
/// an error — a real fault on a capable engine must not be dressed up as a capability gap.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingPgTopQueriesLiveTests
{
    private const int ServerId = -853977;
    private const string ServerName = "pg-top-queries-e2e";

    /* Out of range for a double by construction (#2548), and negative, which is how most real
       pg_stat_statements ids look. */
    private const long OutOfRangeQueryId = -4185925123159566327L;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheReadExecutes_ReturnsItsQueryIdAsAnExactString_AndAnswersAThrowWithTheCapabilityGate()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live get_pg_top_queries test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await SetEngineKindAsync(connection, ct, MonitoredEngineKind.AuroraPostgres);

            /* ── the whole point: two snapshots, and the query must actually RUN ──

               Two, because every block and WAL figure is differenced across the window and a single sample
               has no interval to difference. delta_* carry the rate columns the way the collector stores
               them. */
            var t0 = MinutesAgo(30);
            var t1 = t0.AddSeconds(60);
            await SeedStatsAsync(connection, ct, t0, OutOfRangeQueryId, deltaCalls: 0, deltaTimeMs: 0, deltaRows: 0, walBytes: 1_000);
            await SeedStatsAsync(connection, ct, t1, OutOfRangeQueryId, deltaCalls: 40, deltaTimeMs: 900, deltaRows: 4_000, walBytes: 5_000);

            /* Text for that id, which is what introduced the join — and therefore the ambiguity. Seeded
               deliberately: an empty pg_statement_text would still exercise the LEFT JOIN, but a POPULATED
               one also proves the join actually matches, so a fix that made the query parse by dropping the
               join would fail here instead of passing quietly. */
            await SeedTextAsync(connection, ct, OutOfRangeQueryId, "SELECT * FROM public.widget WHERE id = $1");

            var json = await DarlingMcpPgTopQueries(dataSource);
            var root = JsonDocument.Parse(json).RootElement;

            /* Before anything else: it did not throw. Named explicitly, because "42702: column reference
               queryid is ambiguous" arriving inside a status:error envelope is exactly what shipped for
               months, and an assertion further down would report it as a missing property instead. */
            Assert.False(
                root.TryGetProperty("status", out var status) && status.GetString() == "error",
                $"the read threw instead of executing: {json}");

            var queries = root.GetProperty("queries").EnumerateArray().ToArray();
            var row = Assert.Single(queries);

            /* #2548: a string, and the EXACT digits. As a JSON number this id comes back
               -4185925123159566300 from any double-decoding parser, which joins to nothing. */
            var queryid = row.GetProperty("queryid");
            Assert.Equal(JsonValueKind.String, queryid.ValueKind);
            Assert.Equal(OutOfRangeQueryId.ToString(CultureInfo.InvariantCulture), queryid.GetString());

            /* The join landed. This is the assertion that separates "the query parses" from "the query does
               what #2219 added it for". */
            Assert.Equal("SELECT * FROM public.widget WHERE id = $1", row.GetProperty("query_text").GetString());

            /* Windowed arithmetic still correct after the qualification: the rate columns come from the
               stored deltas and the WAL figure is differenced across the two snapshots. */
            Assert.Equal(40, row.GetProperty("calls").GetInt64());
            Assert.Equal(900, row.GetProperty("total_exec_time_ms").GetInt64());
            Assert.Equal(4_000, row.GetProperty("rows_returned").GetInt64());
            Assert.Equal(4_000, row.GetProperty("wal_bytes").GetInt64());

            /* database_id stays a NUMBER beside the string id — an oid is unsigned 32-bit and cannot round,
               and a guard that let the whole payload become text would not notice. */
            Assert.Equal(JsonValueKind.Number, row.GetProperty("database_id").ValueKind);

            /* ── the throw path, and the gate that now covers it ──

               delta_calls at the bigint extremes: SUM() widens to numeric, and the read's
               CAST(SUM(delta_calls) AS bigint) overflows at RUNTIME. A deterministic fault that needs no
               DDL against the shared store. */
            await DeleteStatsAsync(connection, ct);
            await SeedStatsAsync(connection, ct, t0, OutOfRangeQueryId, deltaCalls: long.MaxValue, deltaTimeMs: 500, deltaRows: 1, walBytes: 0);
            await SeedStatsAsync(connection, ct, t1, OutOfRangeQueryId, deltaCalls: long.MaxValue, deltaTimeMs: 500, deltaRows: 1, walBytes: 0);

            /* Aurora FIRST, and this is the assertion that keeps the fix honest. The collector CAN run here,
               so a genuine fault must still read as a fault. A catch block that answered not_collected
               unconditionally would pass the stock-PostgreSQL case below while quietly converting every
               Aurora outage into "this engine cannot do that". */
            var auroraFault = JsonDocument.Parse(await DarlingMcpPgTopQueries(dataSource)).RootElement;
            Assert.Equal("error", auroraFault.GetProperty("status").GetString());

            /* Stock PostgreSQL is now a SECOND capable engine, not the gap case (#2625): pg_statement_stats
               reads the vanilla pg_stat_statements view here, so the same induced fault must still read as a
               fault. This assertion used to expect not_collected, and flipping it is the point — it is the
               one place in the suite that would have kept insisting stock PostgreSQL cannot answer this. */
            await SetEngineKindAsync(connection, ct, MonitoredEngineKind.Postgres);

            var stockFault = JsonDocument.Parse(await DarlingMcpPgTopQueries(dataSource)).RootElement;
            Assert.Equal("error", stockFault.GetProperty("status").GetString());

            /* And the catch-path GATE still has to speak, or #2532's fix rots the moment its only witness
               moves. With no PostgreSQL flavor left that excludes this collector, the surviving exclusion is
               the DIALECT one: a SQL Server target never receives a PostgreSQL collector at all, and the same
               throw must produce the sentence rather than the SQLSTATE. Different branch of the same gate,
               same guarantee. */
            await SetEngineKindAsync(connection, ct, MonitoredEngineKind.SqlServer);

            var dialectFault = JsonDocument.Parse(await DarlingMcpPgTopQueries(dataSource)).RootElement;
            Assert.Equal("not_collected", dialectFault.GetProperty("status").GetString());

            var gapText = dialectFault.GetProperty("message").GetString()!;
            Assert.Contains("pg_statement_stats", gapText, StringComparison.Ordinal);
            Assert.Contains("never will", gapText, StringComparison.Ordinal);

            /* The raw dialect error must not leak into the sentence — the whole complaint was that a caller
               got 42702 where its sibling got an explanation. */
            Assert.DoesNotContain("42702", gapText, StringComparison.Ordinal);
            Assert.DoesNotContain("out of range", gapText, StringComparison.OrdinalIgnoreCase);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #7909: a statement that ran in one collection interval of the window has ONE stored row in it, because the
    /// collector stores nothing for a pass with no new calls, and its previous row can be hours earlier. That row's
    /// stored deltas already cover the interval that ended at it, and the block increment is its cumulative figure
    /// less the series' latest row before the window, so the statement ranks with both.
    /// </summary>
    [Fact]
    public async Task AStatementWithOneSampleInTheWindow_RanksWithItsCallsAndItsBlockIncrementSinceItsRowBeforeTheWindow()
    {
        var rows = await TopQueriesOverAsync(async (connection, ct) =>
        {
            /* The tool reads the last four hours. The previous row is two hours before that window began. */
            await SeedStatsAsync(connection, ct, MinutesAgo(6 * 60), OutOfRangeQueryId, deltaCalls: 100, deltaTimeMs: 1_000, deltaRows: 10_000, walBytes: 1_000, calls: 100, sharedBlksRead: 1_000);
            await SeedStatsAsync(connection, ct, MinutesAgo(30), OutOfRangeQueryId, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 2_000, calls: 110, sharedBlksRead: 1_100);
        });

        var row = Assert.Single(rows);
        Assert.Equal(10, row.GetProperty("calls").GetInt64());
        Assert.Equal(100, row.GetProperty("total_exec_time_ms").GetInt64());
        Assert.Equal(1_000, row.GetProperty("rows_returned").GetInt64());
        Assert.Equal(100, row.GetProperty("shared_blks_read").GetInt64());
        Assert.Equal(1_000, row.GetProperty("wal_bytes").GetInt64());
    }

    /// <summary>
    /// #7909: every counter covers the same intervals. Three samples a minute apart inside the window, with the
    /// series' previous row an hour before the window began: the stored deltas give 100, 10 and 10 calls, and the
    /// block and WAL increments are taken over the same three intervals, the first against the row before the
    /// window. Blocks per call is then one figure over one set of intervals.
    /// </summary>
    [Fact]
    public async Task ThreeSamplesWithARowBeforeTheWindow_CountCallsAndBlocksOverTheSameThreeIntervals()
    {
        var rows = await TopQueriesOverAsync(async (connection, ct) =>
        {
            var t0 = MinutesAgo(30);
            await SeedStatsAsync(connection, ct, MinutesAgo(5 * 60), OutOfRangeQueryId, deltaCalls: 100, deltaTimeMs: 1_000, deltaRows: 10_000, walBytes: 500, calls: 1_000, sharedBlksRead: 900);
            await SeedStatsAsync(connection, ct, t0, OutOfRangeQueryId, deltaCalls: 100, deltaTimeMs: 1_000, deltaRows: 10_000, walBytes: 1_000, calls: 1_100, sharedBlksRead: 1_000);
            await SeedStatsAsync(connection, ct, t0.AddSeconds(60), OutOfRangeQueryId, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 2_000, calls: 1_110, sharedBlksRead: 1_100);
            await SeedStatsAsync(connection, ct, t0.AddSeconds(120), OutOfRangeQueryId, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 3_000, calls: 1_120, sharedBlksRead: 1_200);
        });

        var row = Assert.Single(rows);
        Assert.Equal(120, row.GetProperty("calls").GetInt64());
        Assert.Equal(1_200, row.GetProperty("total_exec_time_ms").GetInt64());
        Assert.Equal(12_000, row.GetProperty("rows_returned").GetInt64());
        Assert.Equal(300, row.GetProperty("shared_blks_read").GetInt64());
        Assert.Equal(2_500, row.GetProperty("wal_bytes").GetInt64());

        /* 2.5 blocks per call, numerator and denominator over the same three intervals. */
        Assert.Equal(2.5, (double)row.GetProperty("shared_blks_read").GetInt64() / row.GetProperty("calls").GetInt64(), 3);
    }

    /// <summary>
    /// #7909: a first sighting the collector could date stores <c>delta_calls</c> equal to <c>calls</c>, crediting
    /// the whole accrual to the interval, and its block and WAL figures are the cumulative values for the same
    /// reason. There is no earlier row to difference against.
    /// </summary>
    [Fact]
    public async Task AFirstSightingInsideTheWindow_ReportsItsCumulativeBlocksBesideItsCalls()
    {
        var rows = await TopQueriesOverAsync(async (connection, ct) =>
            await SeedStatsAsync(connection, ct, MinutesAgo(30), OutOfRangeQueryId, deltaCalls: 50, deltaTimeMs: 500, deltaRows: 5_000, walBytes: 4_000, calls: 50, sharedBlksRead: 1_000));

        var row = Assert.Single(rows);
        Assert.Equal(50, row.GetProperty("calls").GetInt64());
        Assert.Equal(500, row.GetProperty("total_exec_time_ms").GetInt64());
        Assert.Equal(1_000, row.GetProperty("shared_blks_read").GetInt64());
        Assert.Equal(4_000, row.GetProperty("wal_bytes").GetInt64());
    }

    /// <summary>
    /// #7909: a row the collector stored with <c>delta_calls = 0</c> is an interval it could not measure (a reset it
    /// could not date, or a gap past its max-gap policy, re-baselined with the cumulative counters as read), so the
    /// block and WAL figures contribute nothing beside it, however far its cumulative counters moved from the
    /// series' row before the window. The next measured sample is differenced against that row, not against the seed.
    /// </summary>
    [Fact]
    public async Task AnIntervalTheCollectorCouldNotMeasure_ContributesNothingOnAnyCounter()
    {
        var rows = await TopQueriesOverAsync(async (connection, ct) =>
        {
            var t0 = MinutesAgo(30);
            await SeedStatsAsync(connection, ct, MinutesAgo(6 * 60), OutOfRangeQueryId, deltaCalls: 100, deltaTimeMs: 1_000, deltaRows: 10_000, walBytes: 1_000, calls: 100, sharedBlksRead: 1_000);
            /* The re-baseline: no deltas, cumulative counters 500 blocks and 500 WAL bytes past the seed row. */
            await SeedStatsAsync(connection, ct, t0, OutOfRangeQueryId, deltaCalls: 0, deltaTimeMs: 0, deltaRows: 0, walBytes: 1_500, calls: 150, sharedBlksRead: 1_500);
            await SeedStatsAsync(connection, ct, t0.AddSeconds(60), OutOfRangeQueryId, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 1_600, calls: 160, sharedBlksRead: 1_550);
        });

        var row = Assert.Single(rows);
        Assert.Equal(10, row.GetProperty("calls").GetInt64());
        Assert.Equal(100, row.GetProperty("total_exec_time_ms").GetInt64());
        Assert.Equal(50, row.GetProperty("shared_blks_read").GetInt64());
        Assert.Equal(100, row.GetProperty("wal_bytes").GetInt64());
    }

    /// <summary>
    /// #7909: the PG_BAD_ACTOR drill-down shows the block and WAL figures the fact does not carry, and a statement that
    /// ran once in the window reads the same figures there as in <c>get_pg_top_queries</c>: one stored row in the
    /// window, its previous row two hours before it, so both reads difference that row against the row before the window.
    /// </summary>
    [Fact]
    public async Task AStatementThatRanOnceInTheWindow_ReadsTheSameBlocksInItsBadActorDrillDown()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PG_BAD_ACTOR drill-down parity test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await SetEngineKindAsync(connection, ct, MonitoredEngineKind.Postgres);
            await SeedStatsAsync(connection, ct, MinutesAgo(6 * 60), OutOfRangeQueryId, deltaCalls: 100, deltaTimeMs: 1_000, deltaRows: 10_000, walBytes: 1_000, calls: 100, sharedBlksRead: 1_000);
            await SeedStatsAsync(connection, ct, MinutesAgo(30), OutOfRangeQueryId, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 2_000, calls: 110, sharedBlksRead: 1_100);

            var root = JsonDocument.Parse(await DarlingMcpPgTopQueries(dataSource)).RootElement;
            Assert.False(
                root.TryGetProperty("status", out var status) && status.GetString() == "error",
                $"the read threw instead of executing: {root}");
            var topQueriesRow = Assert.Single(root.GetProperty("queries").EnumerateArray());

            /* The same four-hour window the tool read, through the drill-down for a finding rooted at this statement. */
            var end = SeedNow();
            var key = PgTargetFactKeys.BadActorKey(OutOfRangeQueryId);
            var context = new AnalysisContext
            {
                ServerId = ServerId, ServerName = ServerName, TimeRangeStart = end.AddHours(-4), TimeRangeEnd = end,
                ServerUtcOffset = TimeSpan.Zero, CancellationToken = ct
            };
            var finding = new AnalysisFinding { RootFactKey = key, StoryPath = key, PathKeys = [key], Severity = 1.0 };
            await new PgTargetDrillDownCollector(dataSource).EnrichFindingsAsync([finding], context);
            var detail = JsonSerializer.SerializeToElement(finding.DrillDown!["pg_bad_actor_statements"]).GetProperty(key);

            Assert.Equal(10, detail.GetProperty("calls").GetInt64());
            Assert.Equal(topQueriesRow.GetProperty("calls").GetInt64(), detail.GetProperty("calls").GetInt64());
            Assert.Equal(topQueriesRow.GetProperty("shared_blks_read").GetInt64(), detail.GetProperty("shared_blks_read").GetInt64());
            Assert.Equal(topQueriesRow.GetProperty("shared_blks_hit").GetInt64(), detail.GetProperty("shared_blks_hit").GetInt64());
            Assert.Equal(topQueriesRow.GetProperty("wal_bytes").GetInt64(), detail.GetProperty("wal_bytes").GetInt64());
            Assert.Equal(100, detail.GetProperty("shared_blks_read").GetInt64());
            Assert.Equal(1_000, detail.GetProperty("wal_bytes").GetInt64());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12244: a server whose captures carry zero in every statement's WAL columns (Aurora keeps them at zero) does not report statement WAL.
    /// A statement that ran in the window reads its other figures and a null WAL figure, on the page and in the tool's answer, which carries the note.
    /// </summary>
    [Fact]
    public async Task AServerWhoseCapturesCarryNoWalAnywhere_ReadsNullWal_ForAStatementThatRanInTheWindow()
    {
        var (page, answer) = await PageAndAnswerAsync(limit: 10, async (connection, ct) =>
        {
            var t0 = MinutesAgo(30);
            foreach (var queryId in new[] { OutOfRangeQueryId, OutOfRangeQueryId + 1 })
            {
                await SeedStatsAsync(connection, ct, t0, queryId, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 0, calls: 100, walRecords: 0);
                await SeedStatsAsync(connection, ct, t0.AddSeconds(60), queryId, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 0, calls: 110, walRecords: 0);
            }
        });

        Assert.Equal(2, page.Rows.Count);
        Assert.All(page.Rows, row =>
        {
            Assert.Equal(20, row.Calls);
            Assert.Null(row.WalBytes);
        });

        var queries = answer.GetProperty("queries").EnumerateArray().ToArray();
        Assert.Equal(2, queries.Length);
        Assert.All(queries, q => Assert.Equal(JsonValueKind.Null, q.GetProperty("wal_bytes").ValueKind));
        Assert.Equal(JsonValueKind.String, answer.GetProperty("wal_note").ValueKind);
    }

    /// <summary>
    /// #12244: where any statement has a stored WAL figure above zero the server reports it, so a statement that wrote nothing keeps its zero and the
    /// writer keeps its own figure. The tool carries no WAL note.
    /// </summary>
    [Fact]
    public async Task AServerWhereOneStatementHasAWalFigure_KeepsAZeroOnItsOtherStatements_AndTheWritersFigure()
    {
        const long Reader = OutOfRangeQueryId;
        const long Writer = OutOfRangeQueryId + 1;
        var (page, answer) = await PageAndAnswerAsync(limit: 10, async (connection, ct) =>
        {
            var t0 = MinutesAgo(30);
            await SeedStatsAsync(connection, ct, t0, Reader, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 0, calls: 100);
            await SeedStatsAsync(connection, ct, t0.AddSeconds(60), Reader, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 0, calls: 110);
            await SeedStatsAsync(connection, ct, t0, Writer, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 1_000, calls: 100);
            await SeedStatsAsync(connection, ct, t0.AddSeconds(60), Writer, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 4_000, calls: 110);
        });

        Assert.Equal(0L, Assert.Single(page.Rows, r => r.QueryId == Reader).WalBytes);
        Assert.Equal(3_000L, Assert.Single(page.Rows, r => r.QueryId == Writer).WalBytes);
        Assert.True(answer.TryGetProperty("wal_note", out var note) && note.ValueKind == JsonValueKind.Null);
    }

    /// <summary>
    /// #12244: the server-wide signal covers every statement of the window, not the returned page. The tool fetches <c>limit + 1</c> rows, so
    /// with a limit of one the writer ranks third, past that fetch as well as past the page, and the statement that is shown still reads a zero.
    /// Only a record count above zero is enough to report, too.
    /// </summary>
    [Fact]
    public async Task AWriterOffThePage_StillMakesTheStatementOnThePageReadZero_AndARecordCountAloneCounts()
    {
        const long Reader = OutOfRangeQueryId;
        const long Middle = OutOfRangeQueryId + 2;
        const long Writer = OutOfRangeQueryId + 1;
        var (page, answer) = await PageAndAnswerAsync(limit: 1, async (connection, ct) =>
        {
            var t0 = MinutesAgo(30);
            await SeedStatsAsync(connection, ct, t0, Reader, deltaCalls: 10, deltaTimeMs: 900, deltaRows: 1_000, walBytes: 0, calls: 100, walRecords: 0);
            await SeedStatsAsync(connection, ct, t0.AddSeconds(60), Reader, deltaCalls: 10, deltaTimeMs: 900, deltaRows: 1_000, walBytes: 0, calls: 110, walRecords: 0);
            /* Ranks second by execution time, so it takes the tool's extra fetched row and leaves the writer past it. */
            await SeedStatsAsync(connection, ct, t0, Middle, deltaCalls: 10, deltaTimeMs: 400, deltaRows: 1_000, walBytes: 0, calls: 100, walRecords: 0);
            await SeedStatsAsync(connection, ct, t0.AddSeconds(60), Middle, deltaCalls: 10, deltaTimeMs: 400, deltaRows: 1_000, walBytes: 0, calls: 110, walRecords: 0);
            /* The writer's only figure is a record count: no byte figure, no WAL on any other column. */
            await SeedStatsAsync(connection, ct, t0, Writer, deltaCalls: 10, deltaTimeMs: 10, deltaRows: 1_000, walBytes: 0, calls: 100, walRecords: 50);
            await SeedStatsAsync(connection, ct, t0.AddSeconds(60), Writer, deltaCalls: 10, deltaTimeMs: 10, deltaRows: 1_000, walBytes: 0, calls: 110, walRecords: 80);
        });

        var row = Assert.Single(answer.GetProperty("queries").EnumerateArray());
        Assert.Equal(0L, row.GetProperty("wal_bytes").GetInt64());
        Assert.True(answer.TryGetProperty("wal_note", out var note) && note.ValueKind == JsonValueKind.Null);

        Assert.Equal(Reader, Assert.Single(page.Rows).QueryId);
        Assert.Equal(0L, page.Rows[0].WalBytes);
    }

    /// <summary>
    /// #12244: the PG_BAD_ACTOR drill-down takes its WAL flag over every statement row of the server in the window: null for a statement on a
    /// server that records no WAL, and a zero once another statement of the server has a figure.
    /// </summary>
    [Fact]
    public async Task TheBadActorDrillDown_ReadsNullWalOnAServerThatRecordsNone_AndZeroOnceAnotherStatementHasAFigure()
    {
        const long Writer = OutOfRangeQueryId + 1;
        var (before, after) = await ReadOverAsync(
            async (connection, ct) =>
            {
                var t0 = MinutesAgo(30);
                await SeedStatsAsync(connection, ct, t0, OutOfRangeQueryId, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 0, calls: 100);
                await SeedStatsAsync(connection, ct, t0.AddSeconds(60), OutOfRangeQueryId, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 0, calls: 110);
            },
            async (dataSource, ct) =>
            {
                var none = await BadActorDetailAsync(dataSource, OutOfRangeQueryId, ct);
                await using var connection = await dataSource.OpenConnectionAsync(ct);
                await SeedStatsAsync(connection, ct, MinutesAgo(20), Writer, deltaCalls: 10, deltaTimeMs: 100, deltaRows: 1_000, walBytes: 2_000, calls: 100);
                return (none, await BadActorDetailAsync(dataSource, OutOfRangeQueryId, ct));
            });

        Assert.Equal(20, before.GetProperty("calls").GetInt64());
        Assert.Equal(JsonValueKind.Null, before.GetProperty("wal_bytes").ValueKind);
        Assert.Equal(0L, after.GetProperty("wal_bytes").GetInt64());
    }

    /// <summary>
    /// #8054: the page a caller reads, with the statement text looked up per returned row after the ranking and the cap.
    /// Twelve statements with distinct totals, three samples each plus the series' row before the window, text stored for
    /// the odd-numbered ones only, and one of them the service's own: the top eight come back heaviest first with their
    /// differenced figures and their text, a statement with no stored text still ranks and reads null, the service's
    /// statement is flagged, and when it is left out its slot goes to the ninth, with the window total counting every
    /// statement the cap cut.
    /// </summary>
    [Fact]
    public async Task TheTopPage_RanksEveryStatementWithItsFiguresAndItsText_AndTheServiceFilterStillRunsUnderTheCap()
    {
        const int Statements = 12;
        const int ServiceStatement = 11;
        const int Limit = 8;

        var (withService, withoutService) = await ReadOverAsync(
            async (connection, ct) =>
            {
                var t0 = MinutesAgo(30);
                for (var i = 1; i <= Statements; i++)
                {
                    var queryId = OutOfRangeQueryId + i;
                    await SeedStatsAsync(connection, ct, MinutesAgo(6 * 60), queryId, deltaCalls: 100, deltaTimeMs: 1_000, deltaRows: 10_000, walBytes: 1_000, calls: 100, sharedBlksRead: 1_000);
                    for (var k = 1; k <= 3; k++)
                    {
                        await SeedStatsAsync(connection, ct, t0.AddSeconds(60 * (k - 1)), queryId, deltaCalls: 10, deltaTimeMs: 100 * i, deltaRows: 1_000,
                            walBytes: 1_000 + 500 * k, calls: 100 + 10 * k, sharedBlksRead: 1_000 + 100 * k);
                    }

                    if (i % 2 == 1)
                    {
                        await SeedTextAsync(connection, ct, queryId, TextOf(i));
                    }
                }

                await SeedOwnEntriesAsync(connection, ct, OutOfRangeQueryId + ServiceStatement, """[{"u": 10, "d": 16384}]""");
            },
            async (dataSource, ct) =>
            {
                var end = SeedNow();
                var start = end.AddHours(-4);
                return (
                    await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, start, end, Limit, includeServiceStatements: true, ct),
                    await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, start, end, Limit, includeServiceStatements: false, ct));
            });

        /* Heaviest first, the cap honoured, and the window total over all twelve: 300 * (1 + ... + 12). */
        Assert.Equal(new long[] { 12, 11, 10, 9, 8, 7, 6, 5 }, withService.Rows.Select(r => r.QueryId - OutOfRangeQueryId).ToArray());
        Assert.Equal(23_400, withService.WindowTotalExecTimeMs);
        foreach (var row in withService.Rows)
        {
            var i = row.QueryId - OutOfRangeQueryId;
            Assert.Equal(16384, row.DatabaseId);
            Assert.Equal(30, row.Calls);
            Assert.Equal(300 * i, row.TotalExecTimeMs);
            Assert.Equal(3_000, row.RowsReturned);
            /* The seeded differencing: three measured intervals, the first against the row before the window. */
            Assert.Equal(300, row.SharedBlocksRead);
            Assert.Equal(1_500, row.WalBytes);
            Assert.Equal(i % 2 == 1 ? TextOf((int)i) : null, row.QueryText);
            Assert.Equal(i == ServiceStatement, row.IsServiceStatement);
        }

        /* The service's statement leaves before the cap, so the ninth takes its slot; the total drops by its 3,300 ms. */
        Assert.Equal(new long[] { 12, 10, 9, 8, 7, 6, 5, 4 }, withoutService.Rows.Select(r => r.QueryId - OutOfRangeQueryId).ToArray());
        Assert.Equal(20_100, withoutService.WindowTotalExecTimeMs);
        Assert.All(withoutService.Rows, row => Assert.False(row.IsServiceStatement));
        Assert.All(withoutService.Rows, row => Assert.Equal((row.QueryId - OutOfRangeQueryId) % 2 == 1 ? TextOf((int)(row.QueryId - OutOfRangeQueryId)) : null, row.QueryText));
    }

    /// <summary>
    /// #8054: the statement text is read once per returned row, after the ranking and the cap, never once per sample. 120
    /// statements sampled 24 times each inside the window, every one with 6 KB of stored text, and a page of 20: in the
    /// executed plan, the join that brings <c>query_text</c> in emits as many rows as the page holds, not as many as the
    /// window has samples. Read from the plan's shape (a join node that outputs <c>query_text</c> with the text store
    /// beneath it), never from a buffer count or a timing, so it holds on any store and under any join strategy the
    /// planner picks.
    /// </summary>
    [Fact]
    public async Task TheTopPage_ReadsTheStatementTextOncePerReturnedRow_NotOncePerSample()
    {
        const int Statements = 120;
        const int Samples = 24;
        const int Limit = 20;

        var (page, plan) = await ReadOverAsync(
            async (connection, ct) =>
            {
                await SeedStatsSeriesAsync(connection, ct, MinutesAgo(30), Statements, Samples);
                await SeedTextSeriesAsync(connection, ct, Statements);
            },
            async (dataSource, ct) =>
            {
                var end = SeedNow();
                var start = end.AddHours(-4);
                var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, start, end, Limit, includeServiceStatements: true, ct);
                var plan = await ExplainTopQueriesAsync(dataSource, start, end, Limit, ct);
                return (page, plan);
            });

        using (plan)
        {
            Assert.Equal(Limit, page.Rows.Count);
            Assert.All(page.Rows, row => Assert.Equal(6_080, row.QueryText?.Length));
            AssertTextJoinedOncePerReturnedRow(plan, page.Rows.Count, Statements * Samples);
        }
    }

    /// <summary>#13854: the wide columns leave the table for the kept statements only: the scans emit the page's samples, not the window's.</summary>
    [Fact]
    public async Task TheFigures_AreReadForTheKeptStatementsOnly()
    {
        const int Statements = 120;
        const int Samples = 24;
        const int Limit = 20;

        using var plan = await ReadOverAsync(
            (connection, ct) => SeedStatsSeriesAsync(connection, ct, MinutesAgo(30), Statements, Samples),
            async (dataSource, ct) => await ExplainTopQueriesAsync(dataSource, SeedNow().AddHours(-4), SeedNow(), Limit, ct));

        Assert.Equal(Limit * Samples, RowsReadFromStats(plan.RootElement[0].GetProperty("Plan")), 0.5);
    }

    /// <summary>
    /// #8054: the PG temp-spill drill-down's offender list (<c>PgTargetDrillDownCollector.PgTargetTempSpillStatementsSql</c>)
    /// reads the statement text once per returned offender, after its ranking and its cap, never once per sample. The same
    /// 120 statements and 2,880 samples, every sample writing temp blocks so every statement is an offender, read with the
    /// collector's own binding and cap: the join that brings <c>query_text</c> in emits as many rows as the list holds.
    /// </summary>
    [Fact]
    public async Task TheTempSpillOffenderList_ReadsTheStatementTextOncePerReturnedRow_NotOncePerSample()
    {
        const int Statements = 120;
        const int Samples = 24;

        var (returned, plan) = await ReadOverAsync(
            async (connection, ct) =>
            {
                await SeedStatsSeriesAsync(connection, ct, MinutesAgo(30), Statements, Samples);
                await SeedTextSeriesAsync(connection, ct, Statements);
            },
            async (dataSource, ct) =>
            {
                var end = SeedNow();
                var start = end.AddHours(-4);
                var sql = PgTargetDrillDownCollector.PgTargetTempSpillStatementsSql;
                var cap = PgTargetDrillDownCollector.TempSpillStatementCap;
                return (
                    await CountRowsAsync(dataSource, sql, ct, ServerId, start, end, cap),
                    await ExplainAsync(dataSource, sql, ct, ServerId, start, end, cap));
            });

        using (plan)
        {
            Assert.Equal(PgTargetDrillDownCollector.TempSpillStatementCap, returned);
            AssertTextJoinedOncePerReturnedRow(plan, returned, Statements * Samples);
        }
    }

    private static string TextOf(int i) => $"SELECT {i} FROM public.widget WHERE id = $1";

    private static readonly Regex QueryTextColumn = new(@"\bquery_text\b", RegexOptions.Compiled);

    private static bool IsJoin(JsonElement node) =>
        node.GetProperty("Node Type").GetString() is "Nested Loop" or "Hash Join" or "Merge Join";

    private static bool ReadsTextStore(JsonElement node) =>
        (node.TryGetProperty("Relation Name", out var relation) && relation.GetString() == "pg_statement_text")
        || (node.TryGetProperty("Plans", out var children) && children.EnumerateArray().Any(ReadsTextStore));

    private static bool OutputsQueryText(JsonElement node) =>
        node.TryGetProperty("Output", out var output) && output.EnumerateArray().Any(column => QueryTextColumn.IsMatch(column.GetString() ?? ""));

    /// <summary>Every join node that outputs <c>query_text</c> and reads the text store somewhere beneath it: the place the text is attached.</summary>
    private static void CollectTextJoins(JsonElement node, List<JsonElement> found)
    {
        if (IsJoin(node) && OutputsQueryText(node) && ReadsTextStore(node))
        {
            found.Add(node);
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                CollectTextJoins(child, found);
            }
        }
    }

    /// <summary>The executed plan of the statement that reads the page's figures, over the keys the rank statement keeps.</summary>
    private static async Task<JsonDocument> ExplainTopQueriesAsync(NpgsqlDataSource dataSource, DateTime startUtc, DateTime endUtc, int limit, CancellationToken ct)
    {
        DarlingPgStatementReader.KeptKeys kept;
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        await using (var transaction = await connection.BeginTransactionAsync(ct))
        {
            kept = await DarlingPgStatementReader.ReadKeptKeysAsync(
                connection, transaction, DarlingPgStatementReader.PgTopQueriesRankSql, 30, ServerId, startUtc, endUtc, true, [limit], ct);
        }

        return await ExplainAsync(dataSource, DarlingPgStatementReader.PgTopQueriesSql, ct,
            ServerId, DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified), DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified), limit,
            kept.QueryIds, kept.DatabaseIds, kept.WindowTotalExecTimeMs, kept.WindowReportsWal);
    }

    private static double RowsReadFromStats(JsonElement node) =>
        (ReadsStats(node)
            ? node.GetProperty("Actual Rows").GetDouble() * node.GetProperty("Actual Loops").GetDouble()
            : 0)
        + (node.TryGetProperty("Plans", out var children) ? children.EnumerateArray().Sum(RowsReadFromStats) : 0);

    /// <summary>Where the store's tables are hypertables, a scan names its chunk instead of pg_statement_stats. These plans read no other hypertable.</summary>
    private static bool ReadsStats(JsonElement node) =>
        node.TryGetProperty("Relation Name", out var relation)
        && (relation.GetString() == "pg_statement_stats"
            || (node.TryGetProperty("Schema", out var schema) && schema.GetString() == "_timescaledb_internal"));

    /// <summary>The executed plan of <paramref name="sql"/> with <paramref name="parameters"/> bound in order. One process, so each node's row
    /// count is exact rather than a per-worker average; the setting is local to a transaction that is rolled back.</summary>
    private static async Task<JsonDocument> ExplainAsync(NpgsqlDataSource dataSource, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using (var settings = new NpgsqlCommand("SET LOCAL max_parallel_workers_per_gather = 0", connection, transaction))
        {
            await settings.ExecuteNonQueryAsync(ct);
        }

        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, VERBOSE, BUFFERS, FORMAT JSON) " + sql, connection, transaction);
        foreach (var parameter in parameters)
        {
            command.Parameters.AddWithValue(parameter);
        }

        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        await transaction.RollbackAsync(ct);
        return JsonDocument.Parse(json);
    }

    /// <summary>How many rows <paramref name="sql"/> returns with <paramref name="parameters"/> bound in order.</summary>
    private static async Task<int> CountRowsAsync(NpgsqlDataSource dataSource, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = dataSource.CreateCommand(sql);
        foreach (var parameter in parameters)
        {
            command.Parameters.AddWithValue(parameter);
        }

        var rows = 0;
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows++;
        }

        return rows;
    }

    /// <summary>Every join in <paramref name="plan"/> that attaches the statement text must emit as many rows as the read returned.</summary>
    private static void AssertTextJoinedOncePerReturnedRow(JsonDocument plan, int returnedRows, int samples)
    {
        var root = plan.RootElement[0].GetProperty("Plan");
        var textJoins = new List<JsonElement>();
        CollectTextJoins(root, textJoins);
        Assert.True(textJoins.Count > 0, $"no join in the plan outputs query_text with the text store beneath it: {root}");

        foreach (var join in textJoins)
        {
            var emitted = join.GetProperty("Actual Rows").GetDouble() * join.GetProperty("Actual Loops").GetDouble();
            Assert.True(Math.Abs(emitted - returnedRows) < 0.5,
                $"the {join.GetProperty("Node Type").GetString()} that joins the statement text emitted {emitted} rows for {returnedRows} returned rows over {samples} samples: {root}");
        }
    }

    /// <summary>Seeds through <paramref name="seed"/> on a clean store and returns what <paramref name="read"/> reads off it.</summary>
    private static async Task<T> ReadOverAsync<T>(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task<T>> read)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live get_pg_top_queries page test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await SetEngineKindAsync(connection, ct, MonitoredEngineKind.Postgres);
            await seed(connection, ct);

            var result = await read(dataSource, ct);

            bodySucceeded = true;
            return result;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Seeds through <paramref name="seed"/> on a clean store and returns the rows <c>get_pg_top_queries</c> answers for a
    /// stock PostgreSQL target, failing on the error envelope rather than on a missing property.</summary>
    private static async Task<JsonElement[]> TopQueriesOverAsync(Func<NpgsqlConnection, CancellationToken, Task> seed)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live get_pg_top_queries window test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await SetEngineKindAsync(connection, ct, MonitoredEngineKind.Postgres);
            await seed(connection, ct);

            var root = JsonDocument.Parse(await DarlingMcpPgTopQueries(dataSource)).RootElement;
            Assert.False(
                root.TryGetProperty("status", out var status) && status.GetString() == "error",
                $"the read threw instead of executing: {root}");
            var rows = root.GetProperty("queries").EnumerateArray().ToArray();

            bodySucceeded = true;
            return rows;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#12276: a statement sampled at 50, 30 and 10 minutes ago, read over a brushed range that starts between the first and the second
    /// sample, counts only the samples inside (start, end]. The trailing four-hour read of the same store counts all three.</summary>
    [Fact]
    public async Task ARangeCountsOnlyTheSamplesInsideItsEnds()
    {
        // #12339: one clock read for both ends, so the answer's window_start equals the one sent even across a second boundary.
        var windowStart = Iso(MinutesAgo(40));
        var windowEnd = Iso(MinutesAgo(5));
        var (range, trailing) = await ReadOverAsync(
            async (connection, ct) =>
            {
                await SeedStatsAsync(connection, ct, MinutesAgo(50), OutOfRangeQueryId, deltaCalls: 10, deltaTimeMs: 1_000, deltaRows: 100, walBytes: 0);
                await SeedStatsAsync(connection, ct, MinutesAgo(30), OutOfRangeQueryId, deltaCalls: 20, deltaTimeMs: 2_000, deltaRows: 200, walBytes: 0);
                await SeedStatsAsync(connection, ct, MinutesAgo(10), OutOfRangeQueryId, deltaCalls: 40, deltaTimeMs: 4_000, deltaRows: 400, walBytes: 0);
            },
            async (dataSource, ct) =>
            {
                var rangeAnswer = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(
                    dataSource, ServerName, window_start: windowStart, window_end: windowEnd)).RootElement;
                var trailingAnswer = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, ServerName, 4)).RootElement;
                return (rangeAnswer, trailingAnswer);
            });

        var rangeRow = Assert.Single(range.GetProperty("queries").EnumerateArray());
        Assert.Equal(60, rangeRow.GetProperty("calls").GetInt64());
        Assert.Equal(6_000, rangeRow.GetProperty("total_exec_time_ms").GetInt64());
        Assert.Equal(windowStart, range.GetProperty("window_start").GetString());
        var trailingRow = Assert.Single(trailing.GetProperty("queries").EnumerateArray());
        Assert.Equal(70, trailingRow.GetProperty("calls").GetInt64());
        Assert.False(trailing.TryGetProperty("window_start", out _));
    }

    /// <summary>#12276: the two ends go together, hours_back and as_of are refused beside them, and an end not after the start, a span past
    /// 168 hours and a start older than the store keeps are each refused naming the parameter to change.</summary>
    [Fact]
    public async Task ARangeIsRefusedWhenItIsNotWellFormed()
    {
        var answers = await ReadOverAsync(
            (_, _) => Task.CompletedTask,
            async (dataSource, ct) =>
            {
                var end = MinutesAgo(5);
                var start = MinutesAgo(65);
                async Task<string> Ask(int? hours = null, string? asOf = null, string? from = null, string? to = null) =>
                    await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, ServerName, hours, as_of: asOf, window_start: from, window_end: to);
                return new[]
                {
                    await Ask(hours: 24, from: Iso(start), to: Iso(end)),
                    await Ask(asOf: Iso(end), from: Iso(start), to: Iso(end)),
                    await Ask(from: Iso(start)),
                    await Ask(to: Iso(end)),
                    await Ask(from: Iso(end), to: Iso(start)),
                    await Ask(from: Iso(end.AddHours(-169)), to: Iso(end)),
                    await Ask(from: Iso(end.AddDays(-40)), to: Iso(end.AddDays(-39))),
                };
            });

        string[] parameters = ["hours_back", "as_of", "window_end", "window_start", "window_end", "window_end", "window_start"];
        for (var i = 0; i < parameters.Length; i++)
        {
            var root = JsonDocument.Parse(answers[i]).RootElement;
            Assert.Equal("invalid", root.GetProperty("status").GetString());
            Assert.Contains($"\"parameter\":\"{parameters[i]}\"", answers[i]);
        }
    }

    private static string Iso(DateTime utc) => utc.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);

    private static async Task<string> DarlingMcpPgTopQueries(NpgsqlDataSource dataSource) =>
        await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, ServerName, 4);

    /// <summary>#12244: seeds a stock PostgreSQL target, then reads the four-hour page the reader returns and the tool's answer for the same <paramref name="limit"/>.</summary>
    private static async Task<(DarlingPgStatementReader.PgTopQueriesPage Page, JsonElement Answer)> PageAndAnswerAsync(
        int limit, Func<NpgsqlConnection, CancellationToken, Task> seed) =>
        await ReadOverAsync(seed, async (dataSource, ct) =>
        {
            var end = SeedNow();
            var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, end.AddHours(-4), end, limit, ct);
            var answer = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, ServerName, 4, limit)).RootElement;
            Assert.False(
                answer.TryGetProperty("status", out var status) && status.GetString() == "error",
                $"the read threw instead of executing: {answer}");
            return (page, answer);
        });

    /// <summary>#12244: the PG_BAD_ACTOR drill-down detail for <paramref name="queryId"/> over the last four hours.</summary>
    private static async Task<JsonElement> BadActorDetailAsync(NpgsqlDataSource dataSource, long queryId, CancellationToken ct)
    {
        var end = SeedNow();
        var key = PgTargetFactKeys.BadActorKey(queryId);
        var context = new AnalysisContext
        {
            ServerId = ServerId, ServerName = ServerName, TimeRangeStart = end.AddHours(-4), TimeRangeEnd = end,
            ServerUtcOffset = TimeSpan.Zero, CancellationToken = ct
        };
        var finding = new AnalysisFinding { RootFactKey = key, StoryPath = key, PathKeys = [key], Severity = 1.0 };
        await new PgTargetDrillDownCollector(dataSource).EnrichFindingsAsync([finding], context);
        return JsonSerializer.SerializeToElement(finding.DrillDown!["pg_bad_actor_statements"]).GetProperty(key);
    }

    /// <summary>#5608: the one clock this class seeds and reads by. The tool reads back through the product's clock, so the seed
    /// is never after the real clock: <c>LiveClock.NowNotAfterReal()</c>, the earlier of the test clock and the real clock.</summary>
    private static DateTime SeedNow() => LiveClock.NowNotAfterReal();

    private static DateTime MinutesAgo(int minutes) => SeedNow().AddMinutes(-minutes);

    private static async Task SetEngineKindAsync(NpgsqlConnection connection, CancellationToken ct, string kind) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, kind);

    private static async Task SeedStatsAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc,
        long queryId, long deltaCalls, long deltaTimeMs, long deltaRows, long walBytes, long calls = 100, long sharedBlksRead = 5, long? walRecords = null) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
     calls, total_exec_time_ms, max_exec_time_ms, rows_returned,
     shared_blks_hit, shared_blks_read, storage_blks_read, orcache_blks_hit,
     temp_blks_read, temp_blks_written, wal_bytes, wal_records, max_exec_peakmem_bytes,
     delta_calls, delta_total_exec_time_ms, delta_rows)
VALUES ($1, $2, $3, $4, $5, 16384, 10, TRUE,
        $10, 5000, 91.5, 250,
        10, $11, 3, 2,
        0, 0, $6, $12, 2097152,
        $7, $8, $9)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), ServerId, ServerName,
            queryId, walBytes, deltaCalls, deltaTimeMs, deltaRows, calls, sharedBlksRead, walRecords);

    private static async Task SeedTextAsync(
        NpgsqlConnection connection, CancellationToken ct, long queryId, string text) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_text (server_id, queryid, query_text, first_seen, last_seen)
VALUES ($1, $2, $3, $4, $4)
ON CONFLICT (server_id, queryid) DO UPDATE SET query_text = EXCLUDED.query_text",
            ServerId, queryId, text, DarlingMcpTestData.Naive(SeedNow()));

    /// <summary>The service-own entry list the hourly text fetch stores for a queryid (#7567), as JSON text.</summary>
    private static async Task SeedOwnEntriesAsync(NpgsqlConnection connection, CancellationToken ct, long queryId, string ownEntriesJson) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE pg_statement_text SET own_entries = $3::jsonb WHERE server_id = $1 AND queryid = $2",
            ServerId, queryId, ownEntriesJson);

    /// <summary>One row per (statement, sample), in one statement: statement i is queryid <see cref="OutOfRangeQueryId"/> + i, its
    /// samples a minute apart back from <paramref name="newestUtc"/>, each a measured ten-call interval of i ms, so the totals rank the
    /// statements by i. The temp block counters grow by ten written and five read per sample, so every statement spills in every
    /// interval. The collection ids are drawn from the shared generator so a later row cannot reuse one.</summary>
    private static async Task SeedStatsSeriesAsync(NpgsqlConnection connection, CancellationToken ct, DateTime newestUtc, int statements, int samples)
    {
        long lastCollectionId = 0;
        for (var n = 0; n < statements * samples; n++)
        {
            lastCollectionId = CollectionIdGenerator.Next();
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
     calls, total_exec_time_ms, max_exec_time_ms, rows_returned,
     shared_blks_hit, shared_blks_read, storage_blks_read, orcache_blks_hit,
     temp_blks_read, temp_blks_written, wal_bytes, max_exec_peakmem_bytes,
     delta_calls, delta_total_exec_time_ms, delta_rows)
SELECT $1 + (q.i - 1) * $7 + k.i, $2 - make_interval(mins => k.i), $3, $4, $5 + q.i, 16384, 10, TRUE,
       100 + ($7 - k.i) * 10, 5000, 91.5, 250,
       10, 1000 + ($7 - k.i) * 100, 3, 2,
       ($7 - k.i) * 5, ($7 - k.i) * 10, 1000 + ($7 - k.i) * 500, 2097152,
       10, q.i, 1000
FROM generate_series(1, $6) AS q(i)
CROSS JOIN generate_series(0, $7 - 1) AS k(i)",
            lastCollectionId - statements * samples + 1, DarlingMcpTestData.Naive(newestUtc), ServerId, ServerName, OutOfRangeQueryId, statements, samples);
    }

    /// <summary>6,080 characters of text for each of the <paramref name="statements"/> (190 md5 blocks of a per-statement sequence, so
    /// it does not compress): the size at which a stored statement is kept out of line.</summary>
    private static async Task SeedTextSeriesAsync(NpgsqlConnection connection, CancellationToken ct, int statements) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_text (server_id, queryid, query_text, first_seen, last_seen)
SELECT $1, $2 + q.i,
       (SELECT string_agg(md5((q.i * 1000 + j)::text), '') FROM generate_series(1, 190) AS j),
       $3, $3
FROM generate_series(1, $4) AS q(i)",
            ServerId, OutOfRangeQueryId, DarlingMcpTestData.Naive(SeedNow()), statements);

    private static async Task DeleteStatsAsync(NpgsqlConnection connection, CancellationToken ct) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "DELETE FROM pg_statement_stats WHERE server_id = $1", ServerId);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_statement_stats WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_statement_text WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }
}
