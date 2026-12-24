/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.RegularExpressions;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #2544: the write-side collector. Almost every assertion here is about the VERSION SURFACE, because that
/// is where this collector can actually fail — and it fails in the one way a text-only test cannot normally
/// catch: selecting a column that a major removed raises 42703 at run time on that major only, and takes the
/// whole collection with it. The fleet this was written for is an even split across the 16→17 break, so
/// "works on the version I tested" is not a property worth having.
/// </summary>
public class PgWriteStatsCollectorDefinitionTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    private static CollectorContext MakeContext(int major, bool isAurora = false)
        => new()
        {
            ServerId = 42,
            ServerName = "pg-target",
            CollectionTime = new DateTime(2026, 8, 25, 12, 0, 0, DateTimeKind.Utc),
            Deltas = s_deltas,
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = major,
                IsAurora = isAurora,
            },
            ExcludedDatabases = Array.Empty<string>(),
        };

    /// <summary>Stock PostgreSQL, which is what every version-surface assertion here is about.</summary>
    private static string Sql(int major)
        => PgWriteStatsCollector.Instance.BuildQuery(MakeContext(major)).Text;

    /// <summary>The Aurora flavour of the same major.</summary>
    private static string AuroraSql(int major)
        => PgWriteStatsCollector.Instance.BuildQuery(MakeContext(major, isAurora: true)).Text;

    /// <summary>
    /// The columns 17 REMOVED from <c>pg_stat_bgwriter</c> must not be referenced on 17 or later. Five of
    /// them were renamed into <c>pg_stat_checkpointer</c>; <c>buffers_backend</c> and
    /// <c>buffers_backend_fsync</c> went to <c>pg_stat_io</c> instead and have no successor here at all.
    /// </summary>
    [Theory]
    [InlineData(17)]
    [InlineData(18)]
    [InlineData(19)]
    public void PreSeventeenBgwriterColumns_AreNotSelectedOnSeventeenOrLater(int major)
    {
        var sql = Sql(major);

        foreach (var gone in new[]
        {
            "checkpoints_timed", "checkpoints_req", "checkpoint_write_time", "checkpoint_sync_time",
            "buffers_checkpoint", "buffers_backend", "buffers_backend_fsync",
        })
        {
            /* Word-boundary matched. A plain Contains would fire on the OUTPUT aliases, which deliberately
               keep some of these names (buffers_backend is a stored column on every major, it is simply
               NULL from 17) — the assertion is about what is READ FROM THE VIEW, not what is emitted. */
            Assert.DoesNotMatch(new Regex($@"pg_stat_bgwriter\)[^\n]*\b{gone}\b"), sql);
            Assert.DoesNotMatch(new Regex($@"\b{gone}\s+FROM\s+pg_catalog\.pg_stat_bgwriter"), sql);
        }
    }

    /// <summary>
    /// And the converse: below 17 those columns are exactly where the values must come from, because
    /// <c>pg_stat_checkpointer</c> does not exist there at all. A collector that referenced it on 16 would
    /// fail with 42P01 on half this fleet.
    /// </summary>
    [Theory]
    [InlineData(14)]
    [InlineData(15)]
    [InlineData(16)]
    public void BelowSeventeen_ReadsTheOldColumns_AndNeverTouchesPgStatCheckpointer(int major)
    {
        var sql = Sql(major);

        Assert.DoesNotContain("pg_stat_checkpointer", sql, StringComparison.Ordinal);
        Assert.Contains("checkpoints_timed", sql, StringComparison.Ordinal);
        Assert.Contains("checkpoints_req", sql, StringComparison.Ordinal);
        Assert.Contains("buffers_checkpoint", sql, StringComparison.Ordinal);
        Assert.Contains("buffers_backend", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The 18 hazard, and the specific one #2544 was reopened to describe: <c>pg_stat_wal</c> LOST
    /// <c>wal_write</c>, <c>wal_sync</c>, <c>wal_write_time</c> and <c>wal_sync_time</c>. A collector written
    /// and tested against 17 selects all four and raises 42703 on an 18 target every cycle.
    /// </summary>
    [Theory]
    [InlineData(18)]
    [InlineData(19)]
    public void EighteenAndLater_DoesNotSelectTheRemovedWalColumns(int major)
    {
        var sql = Sql(major);

        foreach (var gone in new[] { "wal_write", "wal_sync", "wal_write_time", "wal_sync_time" })
        {
            /* Qualified with the view's alias, so this fires on a READ of the column and not on the output
               alias of the same name, which is retained on every major and simply carries NULL here. */
            Assert.DoesNotContain($"w.{gone}", sql, StringComparison.Ordinal);
        }
    }

    [Theory]
    [InlineData(14)]
    [InlineData(16)]
    [InlineData(17)]
    public void BelowEighteen_StillReadsTheWalTimingColumns(int major)
    {
        var sql = Sql(major);

        Assert.Contains("w.wal_write_time", sql, StringComparison.Ordinal);
        Assert.Contains("w.wal_sync_time", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Columns that arrived at 18 must not be read below it — the mirror of the removal case, and the one
    /// that would fail on the 26 clusters of this fleet running 17.
    /// </summary>
    [Theory]
    [InlineData(14)]
    [InlineData(16)]
    [InlineData(17)]
    public void BelowEighteen_DoesNotSelectEighteenOnlyColumns(int major)
    {
        var sql = Sql(major);

        /* Asserted as "not READ FROM the view", not "the string is absent". Both names survive as OUTPUT
           ALIASES on every major - the stored shape is the union and simply carries NULL here - so a plain
           absence check fails against a perfectly correct query. */
        Assert.DoesNotMatch(new Regex(@"num_done\s+FROM\s+pg_catalog\.pg_stat_checkpointer"), sql);
        Assert.DoesNotMatch(new Regex(@"slru_written\s+FROM\s+pg_catalog\.pg_stat_checkpointer"), sql);
    }

    /// <summary>
    /// Every version gate is a <c>&gt;=</c> floor, so a future major that keeps 18's shape does not fall off
    /// the end into a column that no longer exists. Asserted by behaviour on a version that does not exist
    /// yet rather than by reading the source for a comparison operator.
    /// </summary>
    [Fact]
    public void AFutureMajor_BehavesLikeTheNewestKnownOne()
        => Assert.Equal(Sql(18), Sql(99));

    /// <summary>
    /// The STORED shape is identical on every major — that is what lets one store hold a 16 and an 18 target
    /// and mean the same thing in both rows. Only the SQL varies.
    /// </summary>
    [Fact]
    public void ThePayloadShape_DoesNotVaryByVersion()
    {
        var columns = PgWriteStatsCollector.Instance.PayloadColumns;

        /* 26 counters and stamps, the postmaster start time #3955 appended, then the timeline id and the recovery state #12106 appended last. */
        Assert.Equal(29, columns.Count);
        Assert.Equal(columns.Count, columns.Select(c => c.Name).Distinct(StringComparer.Ordinal).Count());

        /* One row per SELECT column, in order — a mismatch here is a silently shifted binary COPY, which
           writes every value into the wrong column rather than failing.

           FROM and CROSS JOIN lines are excluded before matching: the two TABLE aliases (AS b, AS w) are
           spelled with the same keyword as the column aliases, and counting them shifted the whole list by
           two while looking like an ordering bug in the collector. */
        foreach (var major in new[] { 14, 16, 17, 18 })
        {
            var selected = Sql(major)
                .Split('\n')
                .Where(line => !line.TrimStart().StartsWith("FROM", StringComparison.Ordinal)
                            && !line.TrimStart().StartsWith("CROSS JOIN", StringComparison.Ordinal))
                .Select(line => Regex.Match(line, @"\bAS\s+([a-z_]+),?\s*$"))
                .Where(m => m.Success)
                .Select(m => m.Groups[1].Value)
                .ToArray();

            Assert.Equal(columns.Select(c => c.Name).ToArray(), selected);
        }
    }

    /// <summary>
    /// <c>wal_bytes</c> is <c>numeric</c> upstream, not <c>bigint</c>, precisely because cumulative WAL
    /// volume may exceed 2^63. Storing it as a bigint would work for years and then wrap.
    /// </summary>
    [Fact]
    public void WalBytes_IsDecimal_NotBigInt()
    {
        var column = PgWriteStatsCollector.Instance.PayloadColumns.Single(c => c.Name == "wal_bytes");

        Assert.Equal(CollectorColumnType.Decimal, column.Type);
    }

    /// <summary>
    /// All three <c>stats_reset</c> stamps are stored, because <c>pg_stat_reset_shared</c> takes a target and
    /// the three families reset independently. A read that differenced across a reset it could not see would
    /// report a negative interval as an enormous positive one.
    /// </summary>
    [Fact]
    public void AllThreeStatsResetStamps_AreStored()
    {
        var names = PgWriteStatsCollector.Instance.PayloadColumns.Select(c => c.Name).ToArray();

        Assert.Contains("checkpointer_stats_reset", names);
        Assert.Contains("bgwriter_stats_reset", names);
        Assert.Contains("wal_stats_reset", names);
    }

    /// <summary>
    /// #6206: <c>pg_stat_wal</c> starts at 14, but the checkpoint and bgwriter counters exist on every major, so the
    /// collector dispatches everywhere and the WAL columns are NULL below 14 (the query never names the view).
    /// </summary>
    [Theory]
    [InlineData(10, true)]
    [InlineData(13, true)]
    [InlineData(14, true)]
    [InlineData(17, true)]
    public void AppliesTo_EveryMajor(int major, bool expected)
        => Assert.Equal(expected, PgWriteStatsCollector.Instance.AppliesTo(
            new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major }));

    /// <summary>
    /// Timestamps come back as naive UTC via <c>AT TIME ZONE 'UTC'</c>, never a bare <c>::timestamp</c> cast
    /// — the cast renders in the SESSION's TimeZone, so a store session east of UTC would record a stamp
    /// hours away from the one the server meant. Same rule <c>pg_stat_io</c> follows. Four on the stock path:
    /// the three <c>stats_reset</c> stamps and the postmaster start time (#3955).
    /// </summary>
    [Fact]
    public void StatsResetStamps_AreConvertedToUtc_NotBareCast()
    {
        var sql = Sql(17);

        Assert.Equal(4, Regex.Matches(sql, @"AT TIME ZONE 'UTC'").Count);
        Assert.DoesNotMatch(new Regex(@"stats_reset\s*::\s*timestamp"), sql);
        Assert.DoesNotMatch(new Regex(@"pg_postmaster_start_time\(\)\s*::\s*timestamp"), sql);
    }

    /// <summary>
    /// #3955: which postmaster produced the snapshot, as the LAST column on every major and on Aurora. A clean
    /// restart keeps the counters (so no <c>stats_reset</c> stamp moves) and PostgreSQL counts its shutdown
    /// checkpoint as requested, so the reads compare this value across consecutive rows to find the intervals
    /// that span a restart. Ungated, because the function is core and readable by any login; converted to naive
    /// UTC like the stamps; schema-qualified like every catalog read; appended last so the positional COPY and an
    /// upgraded store's V139 ALTER agree on where it sits.
    /// </summary>
    [Theory]
    [InlineData(14, false)]
    [InlineData(16, false)]
    [InlineData(17, false)]
    [InlineData(18, false)]
    [InlineData(16, true)]
    [InlineData(18, true)]
    public void ThePostmasterStartTime_IsReadOnEveryMajorAndFlavour_AsTheLastColumn_InUtc(int major, bool isAurora)
    {
        var sql = isAurora ? AuroraSql(major) : Sql(major);

        Assert.Contains("(pg_catalog.pg_postmaster_start_time() AT TIME ZONE 'UTC') AS postmaster_start_time,\n", sql.Replace("\r\n", "\n", StringComparison.Ordinal), StringComparison.Ordinal);

        /* Last until #12106 put the timeline id and the recovery state after it, so it is the third from the end. */
        var columns = PgWriteStatsCollector.Instance.PayloadColumns;
        var postmaster = columns[^3];
        Assert.Equal("postmaster_start_time", postmaster.Name);
        Assert.Equal(CollectorColumnType.Timestamp, postmaster.Type);
        Assert.Equal("timeline_id", columns[^2].Name);
        Assert.Equal("in_recovery", columns[^1].Name);
    }

    /// <summary>
    /// Catalog reads are schema-qualified. <c>pg_catalog</c> is searched implicitly but not necessarily
    /// FIRST, so an unqualified read can resolve to an object a user created in a schema earlier in the
    /// monitoring login's search_path.
    /// </summary>
    [Theory]
    [InlineData(16)]
    [InlineData(17)]
    [InlineData(18)]
    public void EveryCatalogRead_IsSchemaQualified(int major)
    {
        var sql = Sql(major);

        foreach (var view in new[] { "pg_stat_bgwriter", "pg_stat_wal", "pg_stat_checkpointer" })
        {
            foreach (Match match in Regex.Matches(sql, $@"(\S*){Regex.Escape(view)}"))
            {
                Assert.Equal("pg_catalog.", match.Groups[1].Value);
            }
        }
    }

    /// <summary>
    /// Aurora must not NAME <c>pg_stat_wal</c> anywhere - not in the SELECT list and not in the FROM
    /// clause, because naming it is itself the <c>0A000</c>. Asserted as "the view is absent and its alias
    /// is never dereferenced" rather than "the join line is gone": dropping the join while leaving one
    /// <c>w.</c> reference behind would still be a syntax error on every target, and dropping the columns
    /// while leaving the join behind would still raise 0A000 on every Aurora target. Both halves have to
    /// hold, so both are checked.
    /// </summary>
    [Theory]
    [InlineData(14)]
    [InlineData(16)]
    [InlineData(17)]
    [InlineData(18)]
    [InlineData(99)]
    public void Aurora_NeitherNamesPgStatWal_NorDereferencesItsAlias(int major)
    {
        var sql = AuroraSql(major);

        Assert.DoesNotContain("pg_stat_wal", sql, StringComparison.Ordinal);
        Assert.DoesNotMatch(new Regex(@"\bw\."), sql);
    }

    /// <summary>
    /// The point of the branch: on Aurora the checkpointer and background-writer columns are still READ,
    /// not NULLed alongside the WAL ones. That is the mutation this catches and the only one - a branch
    /// that widened to NULL b.buffers_clean too fails here and passes everything else.
    ///
    /// <para>It does NOT catch gating the collector off on Aurora, because this reaches BuildQuery
    /// directly and never consults the gate. <see cref="AppliesTo_StillPassesOnAurora"/> is the pin for
    /// that, and the two are separate on purpose: the wrong fixes are different edits and a single
    /// assertion covering both would name neither when it failed.</para>
    /// </summary>
    [Theory]
    [InlineData(16)]
    [InlineData(17)]
    public void Aurora_StillReadsTheCheckpointerAndBgwriterColumns(int major)
    {
        var sql = AuroraSql(major);

        Assert.Contains("pg_catalog.pg_stat_bgwriter", sql, StringComparison.Ordinal);
        Assert.Contains("b.buffers_clean", sql, StringComparison.Ordinal);
        Assert.Contains("b.maxwritten_clean", sql, StringComparison.Ordinal);
        Assert.Contains("b.buffers_alloc", sql, StringComparison.Ordinal);
        Assert.Contains("bgwriter_stats_reset", sql, StringComparison.Ordinal);

        /* 17 moved these into pg_stat_checkpointer; below it they are still inside pg_stat_bgwriter. Either
           way the checkpoint counters must be READ, which is what the version branches already decide. */
        Assert.Contains(major >= 17 ? "pg_catalog.pg_stat_checkpointer" : "checkpoints_timed",
            sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The stored shape is the UNION and does not vary by FLAVOUR either - same 27 aliases, same order as
    /// the stock path of the same major. <see cref="ThePayloadShape_DoesNotVaryByVersion"/> pins this
    /// against the version axis; without the flavour twin, an Aurora branch could omit a column instead of
    /// NULLing it and shift every ordinal after it, which is the failure that class of change makes.
    /// </summary>
    [Theory]
    [InlineData(16)]
    [InlineData(17)]
    [InlineData(18)]
    public void Aurora_KeepsTheSamePayloadOrdinalsAsStock(int major)
    {
        /* Same line-based extraction ThePayloadShape_DoesNotVaryByVersion uses, and for the same reason:
           the TABLE aliases (AS b, AS w) share the keyword with the column aliases, so a naive match
           picks them up and shifts the list while looking like an ordering bug. Aurora has one table
           alias and stock has two, so a naive match here would not merely be wrong - it would differ
           BETWEEN the two shapes and make the flavour comparison below fail for the wrong reason. */
        static string[] Aliases(string sql)
            => sql.Split('\n')
                .Where(line => !line.TrimStart().StartsWith("FROM", StringComparison.Ordinal)
                            && !line.TrimStart().StartsWith("CROSS JOIN", StringComparison.Ordinal))
                .Select(line => Regex.Match(line, @"\bAS\s+([a-z_]+),?\s*$"))
                .Where(m => m.Success)
                .Select(m => m.Groups[1].Value)
                .ToArray();

        var expected = PgWriteStatsCollector.Instance.PayloadColumns.Select(c => c.Name).ToArray();

        Assert.Equal(expected, Aliases(AuroraSql(major)));
        Assert.Equal(Aliases(Sql(major)), Aliases(AuroraSql(major)));
    }

    /// <summary>
    /// Two reset-stamp conversions on Aurora, not three: <c>wal_stats_reset</c> has no source to convert, so it
    /// is a typed NULL. The stock path keeps all three, which
    /// <see cref="StatsResetStamps_AreConvertedToUtc_NotBareCast"/> already holds. A NULL rather than a
    /// bare cast matters for the same reason it does across majors: a read that differences a counter must
    /// not be able to mistake an unavailable reset point for a known one. The third conversion here is the
    /// postmaster start time (#3955), which Aurora does supply.
    /// </summary>
    [Fact]
    public void Aurora_ConvertsOnlyTheTwoResetStampsItCanRead()
    {
        var sql = AuroraSql(17);

        Assert.Equal(3, Regex.Matches(sql, @"AT TIME ZONE 'UTC'").Count);
        Assert.Equal(2, Regex.Matches(sql, @"stats_reset AT TIME ZONE 'UTC'").Count);
        Assert.Contains("NULL::timestamp", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The stock path is UNCHANGED by the flavour branch - it still CROSS JOINs the view and still reads
    /// the WAL counters. Without this, making the Aurora assertions pass by dropping the join everywhere
    /// would go unnoticed, and stock PostgreSQL would silently lose the WAL half.
    /// </summary>
    [Theory]
    [InlineData(16)]
    [InlineData(17)]
    public void StockPostgres_StillCrossJoinsPgStatWal_AndReadsItsCounters(int major)
    {
        var sql = Sql(major);

        Assert.Contains("CROSS JOIN pg_catalog.pg_stat_wal AS w", sql, StringComparison.Ordinal);
        Assert.Contains("w.wal_records", sql, StringComparison.Ordinal);
        Assert.Contains("w.wal_bytes::numeric(38,0)", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The gate keeps passing on Aurora. This is the pin that stops the tempting wrong fix: an
    /// <c>AppliesTo</c> that excluded Aurora would also silence the 0A000, and
    /// <see cref="CollectorEngineCapability"/> would then derive a PERMANENT engine gap - telling an
    /// operator the checkpoint and WAL write counters can never be collected on Aurora, when two thirds of
    /// them now are.
    /// </summary>
    [Theory]
    [InlineData(16)]
    [InlineData(17)]
    public void AppliesTo_StillPassesOnAurora(int major)
        => Assert.True(PgWriteStatsCollector.Instance.AppliesTo(new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.PostgreSql,
            PostgresMajorVersion = major,
            IsAurora = true,
        }));
}
