/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Pins the pg_stat_database collector (#2539): the table name that must NOT shadow the catalog view, the
/// gate that deliberately gates on nothing, the UTC conversion, and the two shapes of NULL this view really
/// produces — the shared-relations row with no database name, and a <c>stats_reset</c> that is NULL until
/// the first reset ever.
/// </summary>
[Trait("Stage", "Guard")]
public class PgDatabaseStatsCollectorDefinitionTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    private static CollectorContext MakeContext(int major = 17, ICollectorDeltaCalculator? deltas = null, DateTime? at = null, int serverId = 42)
        => new()
        {
            ServerId = serverId,
            ServerName = "pg-target",
            CollectionTime = at ?? new DateTime(2026, 8, 20, 12, 0, 0, DateTimeKind.Utc),
            Deltas = deltas ?? s_deltas,
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = major,
            },
            ExcludedDatabases = Array.Empty<string>(),
        };

    /// <summary>
    /// The table name is the one thing here that cannot be changed later without a migration, and it must
    /// not be <c>pg_stat_database</c>: pg_catalog is searched before search_path, so a store table by that
    /// name makes every unqualified read resolve to the MONITORING store's own view.
    /// </summary>
    [Fact]
    public void Identity_Pinned_AndTheTableDoesNotShadowTheCatalogView()
    {
        Assert.Equal("pg_database_stats", PgDatabaseStatsCollector.Instance.Name);
        Assert.Equal("pg_database_stats", PgDatabaseStatsCollector.Instance.TargetTable);
        Assert.Equal(CollectorTargetEngine.PostgreSql, PgDatabaseStatsCollector.Instance.TargetEngine);

        Assert.NotEqual("pg_stat_database", PgDatabaseStatsCollector.Instance.TargetTable);
    }

    /// <summary>
    /// Every PostgreSQL major, Aurora or not, writer or replica. Each of those is a decision:
    /// <list type="bullet">
    /// <item>No version floor — the newest column selected (temp_files / temp_bytes / deadlocks) arrived in
    /// PostgreSQL 9.2, so copying pg_stat_io's PG16 gate would have gated off a working view.</item>
    /// <item>No Aurora gate — this is core PostgreSQL, and it is the ONLY temp-file evidence a stock
    /// PostgreSQL target has, because pg_statement_stats reads aurora_stat_statements().</item>
    /// <item>No recovery gate — a sort on a read replica spills exactly the way it does on a writer, and a
    /// replica is where the heavy reporting queries usually are.</item>
    /// </list>
    /// </summary>
    [Theory]
    [InlineData(13, false, false)]
    [InlineData(15, false, true)]
    [InlineData(16, true, false)]
    [InlineData(17, true, true)]
    [InlineData(0, false, false)]
    public void AppliesToEveryPostgresTarget_IncludingStockAndReplicas(int major, bool isAurora, bool inRecovery)
    {
        Assert.True(PgDatabaseStatsCollector.Instance.AppliesTo(new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.PostgreSql,
            PostgresMajorVersion = major,
            IsAurora = isAurora,
            IsInRecovery = inRecovery,
        }));
    }

    /// <summary>
    /// The composed gate still refuses a SQL Server target: the collector's own AppliesTo says yes to
    /// everything, so the ENGINE half is the only thing standing between this PostgreSQL query text and a
    /// SQL Server connection. Asserting the collector's gate alone would not see that.
    /// </summary>
    [Fact]
    public void TheEngineHalfOfTheDispatchGateStillRefusesASqlServerTarget()
    {
        Assert.False(CollectorCatalog.AppliesTo(PgDatabaseStatsCollector.Instance, new CollectorTargetInfo()));
        Assert.True(CollectorCatalog.AppliesTo(
            PgDatabaseStatsCollector.Instance,
            new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql }));
    }

    /// <summary>
    /// Cluster-wide, so no per-database fan-out — which is what makes a per-minute cadence affordable and
    /// is the third leg of the per-database STORAGE argument (the grain is free, not paid for).
    /// </summary>
    [Fact]
    public void DoesNotRunPerDatabase()
    {
        Assert.False(PgDatabaseStatsCollector.Instance.RunsPerDatabase(MakeContext().Target));
    }

    /// <summary>
    /// The four questions, each present by name, plus the reset timestamp. A column dropped from the query
    /// is a silent capability loss — the payload column would still exist and would simply always be NULL.
    /// </summary>
    [Theory]
    [InlineData("d.temp_files")]
    [InlineData("d.temp_bytes")]
    [InlineData("d.blks_read")]
    [InlineData("d.blks_hit")]
    [InlineData("d.deadlocks")]
    [InlineData("d.xact_commit")]
    [InlineData("d.xact_rollback")]
    [InlineData("d.numbackends")]       // V133 (#3691): the one level in the row, the saturation numerator
    public void SelectsEveryCounterTheFourQuestionsNeed(string column)
    {
        Assert.Contains(column, PgDatabaseStatsCollector.Instance.BuildQuery(MakeContext()).Text, StringComparison.Ordinal);
    }

    /// <summary>
    /// <c>timestamptz::text</c> renders in the SESSION's TimeZone and the store contract is naive UTC, so
    /// the conversion has to be explicit. Byte-identical to UTC on every instance in the fleet, which is
    /// exactly why it survives every probe and has to be pinned instead.
    /// </summary>
    [Fact]
    public void ConvertsStatsResetToUtcExplicitly()
    {
        var sql = PgDatabaseStatsCollector.Instance.BuildQuery(MakeContext()).Text;

        Assert.Contains("(d.stats_reset AT TIME ZONE 'UTC')", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("stats_reset::timestamp", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// From 14 to 17 the text is one statement: the session columns exist there. Below 14 (and on an unknown
    /// version) the same seven columns are selected as NULL so the row shape never changes, and the text
    /// never names a column the server lacks (#12053).
    /// </summary>
    [Fact]
    public void TheQueryIsIdenticalFrom14Up_AndSelectsTheSessionColumnsAsNullBelow()
    {
        var from14 = new[] { 14, 15, 16, 17 }
            .Select(m => PgDatabaseStatsCollector.Instance.BuildQuery(MakeContext(m)).Text)
            .Distinct(StringComparer.Ordinal)
            .ToArray();
        Assert.Single(from14);
        Assert.Contains("d.session_time", from14[0], StringComparison.Ordinal);
        Assert.Contains("d.sessions_killed", from14[0], StringComparison.Ordinal);

        foreach (var major in new[] { 13, 0 })
        {
            var below = PgDatabaseStatsCollector.Instance.BuildQuery(MakeContext(major)).Text;
            Assert.DoesNotContain("d.session_time", below, StringComparison.Ordinal);
            Assert.DoesNotContain("d.sessions_killed", below, StringComparison.Ordinal);
            Assert.Contains("AS session_time", below, StringComparison.Ordinal);
            Assert.Contains("AS sessions_killed", below, StringComparison.Ordinal);
        }

        /* #12134 (V386): the two parallel worker counters are PostgreSQL 18 columns. From 18 they are read from the view,
           and below it (and on an unknown version) they are selected as NULL so the row shape never changes and a server
           without them stores NULL, never zero. */
        foreach (var major in new[] { 18, 19 })
        {
            var at18 = PgDatabaseStatsCollector.Instance.BuildQuery(MakeContext(major)).Text;
            Assert.Contains("d.parallel_workers_to_launch", at18, StringComparison.Ordinal);
            Assert.Contains("d.parallel_workers_launched", at18, StringComparison.Ordinal);
        }

        foreach (var major in new[] { 17, 14, 13, 0 })
        {
            var below18 = PgDatabaseStatsCollector.Instance.BuildQuery(MakeContext(major)).Text;
            Assert.DoesNotContain("d.parallel_workers", below18, StringComparison.Ordinal);
            Assert.Contains("AS parallel_workers_to_launch", below18, StringComparison.Ordinal);
            Assert.Contains("AS parallel_workers_launched", below18, StringComparison.Ordinal);
        }

        // checksum_failures is a PostgreSQL 12 column: selected as NULL below it, so a PostgreSQL 10 or 11 target reads (#12053).
        Assert.Contains("d.checksum_failures", PgDatabaseStatsCollector.Instance.BuildQuery(MakeContext(12)).Text, StringComparison.Ordinal);
        foreach (var major in new[] { 11, 10, 0 })
        {
            var below = PgDatabaseStatsCollector.Instance.BuildQuery(MakeContext(major)).Text;
            Assert.DoesNotContain("d.checksum_failures", below, StringComparison.Ordinal);
            Assert.Contains("AS checksum_failures", below, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The columns PostgreSQL added after the oldest major this repo monitors (13) and are not gated here
    /// are absent (the two PostgreSQL 18 parallel worker columns are gated since V386, #12134): selecting one without a floor would fail the whole collection every cycle on an older
    /// major with "column does not exist". The 12 and 14 columns are kept since V367 (#12053), each gated
    /// by <c>BuildQueryText</c>.
    /// </summary>
    [Theory]
    [InlineData("checksum_last_failure")]      // PostgreSQL 12, kept out on its own merits
    public void SelectsNoColumnThatWouldNeedAVersionFloor(string column)
    {
        foreach (var major in new[] { 0, 13, 14, 18 })
        {
            Assert.DoesNotContain(column, PgDatabaseStatsCollector.Instance.BuildQuery(MakeContext(major)).Text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void PayloadColumns_OrderAndKeyTypes_Pinned()
    {
        var columns = PgDatabaseStatsCollector.Instance.PayloadColumns;

        Assert.Equal(31, columns.Count);
        Assert.Equal(
            new[]
            {
                "database_name", "xact_commit", "xact_rollback", "blks_read", "blks_hit",
                "temp_files", "temp_bytes", "deadlocks", "stats_reset", "numbackends",
                "conflicts", "checksum_failures", "tup_returned", "tup_fetched", "tup_inserted",
                "tup_updated", "tup_deleted", "session_time", "active_time", "idle_in_transaction_time",
                "sessions", "sessions_abandoned", "sessions_fatal", "sessions_killed",
                "lock_table_entries", "background_worker_count", "prepared_xact_count", "oldest_prepared_xact_seconds",
                "parallel_workers_to_launch", "parallel_workers_launched", "postmaster_start_time",
            },
            columns.Select(c => c.Name).ToArray());

        Assert.Equal(CollectorColumnType.Varchar, columns[0].Type);
        Assert.Equal(CollectorColumnType.BigInt, columns[5].Type);      // temp_files
        Assert.Equal(CollectorColumnType.Timestamp, columns[8].Type);   // stats_reset
        /* V133 (#3691): numbackends is an Integer appended after the original nine columns, because an upgraded
           store's ALTER can only append and the writer is positional. Integer because it is a per-database
           connection count, not a 64-bit cumulative counter. V367 (#12053) appends fourteen counters after it. */
        Assert.Equal(CollectorColumnType.Integer, columns[9].Type);     // numbackends
        Assert.Equal(CollectorColumnType.BigInt, columns[10].Type);     // conflicts
        Assert.Equal(CollectorColumnType.Double, columns[17].Type);     // session_time, in milliseconds
        Assert.Equal(CollectorColumnType.BigInt, columns[23].Type);     // sessions_killed
        Assert.Equal("sessions_killed", columns[23].Name);
        Assert.Equal(CollectorColumnType.Integer, columns[24].Type);    // lock_table_entries (V382, #12134)
        Assert.Equal(CollectorColumnType.BigInt, columns[29].Type);     // parallel_workers_launched (V386, #12134)
        Assert.Equal(CollectorColumnType.Timestamp, columns[^1].Type);  // postmaster_start_time (V424, #14506), LAST
        var select = PgDatabaseStatsCollector.Instance.BuildQuery(MakeContext()).Text;
        Assert.True(select.IndexOf("AS numbackends", StringComparison.Ordinal) > select.IndexOf("AS stats_reset", StringComparison.Ordinal),
            "numbackends must be selected after stats_reset so the positional reader and the appended column agree");
        Assert.True(select.IndexOf("AS conflicts", StringComparison.Ordinal) > select.IndexOf("AS numbackends", StringComparison.Ordinal),
            "the V367 counters must be selected after numbackends so the positional reader and the appended columns agree");
    }

    /// <summary>
    /// A normal row: every counter populated, and a reset timestamp that has been set at some point.
    /// </summary>
    [Fact]
    public async Task ReadsAFullyPopulatedRow()
    {
        var reader = new FakeCollectorDataReader(
            new object[]
            {
                "appdb",
                18_442_113L, 90_115L,                       // xact_commit, xact_rollback
                4_112_889L, 10_150_937_570L,                // blks_read, blks_hit
                214L, 9_663_676_416L,                       // temp_files, temp_bytes
                3L,                                         // deadlocks
                new DateTime(2026, 5, 18, 7, 4, 22, DateTimeKind.Unspecified),
                37,                                         // numbackends (V133): an int, a level
                5L, 2L,                                     // conflicts, checksum_failures (V367)
                900_001L, 450_002L, 31L, 22L, 11L,          // tup_returned, tup_fetched, tup_inserted, tup_updated, tup_deleted
                86_400_000.5, 3_600_000.25, 1_500.75,       // session_time, active_time, idle_in_transaction_time (ms)
                1_204L, 7L, 3L, 1L,                         // sessions, abandoned, fatal, killed
                DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, // lock_table_entries, background_worker_count, prepared_xact_count, oldest_prepared_xact_seconds (V382)
                120L, 90L,                                  // parallel_workers_to_launch, parallel_workers_launched (V386)
                new DateTime(2026, 5, 1, 6, 0, 0, DateTimeKind.Unspecified), // postmaster_start_time (V424)
            });

        var rows = await new PgDatabaseStatsCollector().ReadAsync(reader, MakeContext(), CancellationToken.None);

        var row = Assert.Single(rows);
        Assert.Equal("appdb", row.DatabaseName);
        Assert.Equal(37, row.Numbackends);
        Assert.Equal(new DateTime(2026, 5, 1, 6, 0, 0), row.PostmasterStartTime);
        Assert.Equal(214L, row.TempFiles);
        Assert.Equal(9_663_676_416L, row.TempBytes);
        Assert.Equal(3L, row.Deadlocks);
        Assert.Equal(90_115L, row.XactRollback);
        Assert.Equal(new DateTime(2026, 5, 18, 7, 4, 22), row.StatsReset);

        /* V367 (#12053): each new column is read from its own ordinal, so two columns swapped in the SELECT or
           the reader fail here on distinct values. */
        Assert.Equal(5L, row.Conflicts);
        Assert.Equal(2L, row.ChecksumFailures);
        Assert.Equal(900_001L, row.TupReturned);
        Assert.Equal(450_002L, row.TupFetched);
        Assert.Equal(31L, row.TupInserted);
        Assert.Equal(22L, row.TupUpdated);
        Assert.Equal(11L, row.TupDeleted);
        Assert.Equal(86_400_000.5, row.SessionTimeMs);
        Assert.Equal(3_600_000.25, row.ActiveTimeMs);
        Assert.Equal(1_500.75, row.IdleInTransactionTimeMs);
        Assert.Equal(1_204L, row.Sessions);
        Assert.Equal(7L, row.SessionsAbandoned);
        Assert.Equal(3L, row.SessionsFatal);
        Assert.Equal(1L, row.SessionsKilled);
        Assert.Equal(120L, row.ParallelWorkersToLaunch);
        Assert.Equal(90L, row.ParallelWorkersLaunched);
    }

    /// <summary>
    /// The fourteen V367 counters are kept on one capture in fifteen minutes (#12053): the first capture of a target fills
    /// them, the ones until fifteen minutes have passed write NULL, and the next fill is on the first capture at or past
    /// fifteen minutes. A second target has its own clock. The base counters are kept on every capture.
    /// </summary>
    [Fact]
    public async Task KeepsTheV367CountersOnOneCaptureInFifteenMinutes()
    {
        var collector = new PgDatabaseStatsCollector();
        var start = new DateTime(2026, 8, 20, 12, 0, 0, DateTimeKind.Utc);

        async Task<PgDatabaseStatsCollector.Row> CaptureAsync(DateTime at, int serverId)
        {
            var reader = new FakeCollectorDataReader(
                new object[]
                {
                    "appdb", 10L, 1L, 2L, 3L, 0L, 0L, 0L, DBNull.Value, 4,
                    5L, 2L, 900L, 450L, 31L, 22L, 11L,
                    86_400.5, 3_600.25, 1_500.75,
                    1_204L, 7L, 3L, 1L,
                    DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, // lock_table_entries, background_worker_count, prepared_xact_count, oldest_prepared_xact_seconds (V382)
                    12L, 9L,
                    new DateTime(2026, 8, 1, 6, 0, 0),      // postmaster_start_time (V424)
                });
            var rows = await collector.ReadAsync(reader, MakeContext(17, null, at, serverId), CancellationToken.None);
            return Assert.Single(rows);
        }

        var first = await CaptureAsync(start, 42);
        Assert.Equal(900L, first.TupReturned);
        Assert.Equal(1_204L, first.Sessions);

        foreach (var minutes in new[] { 1, 7, 14 })
        {
            var between = await CaptureAsync(start.AddMinutes(minutes), 42);
            Assert.Equal(10L, between.XactCommit);
            Assert.Equal(4, between.Numbackends);
            Assert.NotNull(between.PostmasterStartTime);
            Assert.Null(between.TupReturned);
            Assert.Null(between.Conflicts);
            Assert.Null(between.ChecksumFailures);
            Assert.Null(between.SessionTimeMs);
            Assert.Null(between.Sessions);
            Assert.Null(between.SessionsKilled);
            Assert.Null(between.ParallelWorkersToLaunch);
            Assert.Null(between.ParallelWorkersLaunched);
        }

        /* Fifteen minutes after the FILL, not after the last capture. */
        var second = await CaptureAsync(start.AddMinutes(15), 42);
        Assert.Equal(900L, second.TupReturned);
        Assert.Equal(12L, second.ParallelWorkersToLaunch);
        Assert.Equal(86_400.5, second.SessionTimeMs);
        Assert.Null((await CaptureAsync(start.AddMinutes(16), 42)).TupReturned);

        var otherTarget = await CaptureAsync(start.AddMinutes(16), 43);
        Assert.Equal(900L, otherTarget.TupReturned);
    }

    /// <summary>
    /// A server below 14 selects the session columns as NULL, and they arrive as null, never zero: no
    /// sessions counted is not the same as a server that does not count them (#12053).
    /// </summary>
    [Fact]
    public async Task ReadsTheSessionColumnsOfAPre14ServerAsNull()
    {
        var reader = new FakeCollectorDataReader(
            new object[]
            {
                "appdb", 1L, 0L, 2L, 3L, 0L, 0L, 0L, DBNull.Value, 4,
                0L, 0L, 10L, 9L, 8L, 7L, 6L,
                DBNull.Value, DBNull.Value, DBNull.Value,
                DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value,
                DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, // lock_table_entries, background_worker_count, prepared_xact_count, oldest_prepared_xact_seconds (V382)
                DBNull.Value, DBNull.Value,
                DBNull.Value,                               // postmaster_start_time (V424)
            });

        var rows = await new PgDatabaseStatsCollector().ReadAsync(reader, MakeContext(13), CancellationToken.None);

        var row = Assert.Single(rows);
        Assert.Equal(0L, row.Conflicts);
        Assert.Equal(6L, row.TupDeleted);
        Assert.Null(row.SessionTimeMs);
        Assert.Null(row.ActiveTimeMs);
        Assert.Null(row.IdleInTransactionTimeMs);
        Assert.Null(row.Sessions);
        Assert.Null(row.SessionsAbandoned);
        Assert.Null(row.SessionsFatal);
        Assert.Null(row.SessionsKilled);
    }

    /// <summary>
    /// PostgreSQL's own shared-relations row: <c>datname</c> is NULL, and it must arrive as null rather
    /// than being dropped or turned into a sentinel string. Its block counters are real, and the read keys
    /// its series on that NULL.
    /// </summary>
    [Fact]
    public async Task PreservesTheNullDatabaseNameOfTheSharedRelationsRow()
    {
        var reader = new FakeCollectorDataReader(
            new object[]
            {
                DBNull.Value,
                0L, 0L,
                8_412L, 1_004_991L,
                0L, 0L,
                0L,
                DBNull.Value,
                DBNull.Value,
                DBNull.Value, DBNull.Value,
                DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value,
                DBNull.Value, DBNull.Value, DBNull.Value,
                DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value,
                DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, // lock_table_entries, background_worker_count, prepared_xact_count, oldest_prepared_xact_seconds (V382)
                DBNull.Value, DBNull.Value,
                DBNull.Value,                               // postmaster_start_time (V424)
            });

        var rows = await new PgDatabaseStatsCollector().ReadAsync(reader, MakeContext(), CancellationToken.None);

        var row = Assert.Single(rows);
        Assert.Null(row.DatabaseName);
        Assert.Equal(1_004_991L, row.BlksHit);

        /* A NULL numbackends arrives as null, not 0 (V133): the shared-relations row has no backends of its
           own and the engine reports it that way; a reader that coerced it would count zero connections. */
        Assert.Null(row.Numbackends);

        /* NULL stats_reset is the ordinary state of a server nobody has ever reset, and it means exactly
           "never reset" — not "unknown", and certainly not zero. */
        Assert.Null(row.StatsReset);

        /* A real zero stays a zero, so "no temp files" is distinguishable from "not reported". */
        Assert.Equal(0L, row.TempFiles);
    }

    [Fact]
    public async Task ReturnsNoRowsWhenTheViewReturnsNone()
    {
        var rows = await new PgDatabaseStatsCollector().ReadAsync(
            new FakeCollectorDataReader(), MakeContext(), CancellationToken.None);

        Assert.Empty(rows);
    }

    /// <summary>
    /// No stored deltas: the raw cumulative counter is stored and the window is differenced at read time,
    /// so a reset stays visible in the data rather than being smoothed away at write time by a delta the
    /// reader cannot re-derive.
    /// </summary>
    [Fact]
    public void TakesNoDeltas()
    {
        var deltas = new RecordingCollectorDeltaCalculator();

        PgDatabaseStatsCollector.Instance.WritePayload(
            new PgDatabaseStatsCollector.Row("appdb", 1, 0, 2, 3, 0, 0, 0, null, 12, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
            new RecordingCollectorRowWriter(),
            MakeContext(deltas: deltas));

        Assert.Empty(deltas.Calls);
    }

    /// <summary>
    /// Every payload column is written, in order. WritePayload is positional, so a column added without a
    /// matching Value() shifts everything after it and stores data that is silently wrong.
    /// </summary>
    [Fact]
    public void WritesEveryPayloadColumnInOrder()
    {
        var writer = new RecordingCollectorRowWriter();
        var reset = new DateTime(2026, 5, 18, 7, 4, 22);
        var started = new DateTime(2026, 5, 1, 6, 0, 0);

        PgDatabaseStatsCollector.Instance.WritePayload(
            new PgDatabaseStatsCollector.Row(null, 10, 1, 20, 30, 4, 5_000, 2, reset, 41, 5, 6, 70, 71, 72, 73, 74, 8.5, 9.5, 10.5, 110, 12, 13, 14, ParallelWorkersToLaunch: 150, ParallelWorkersLaunched: 140, PostmasterStartTime: started),
            writer,
            MakeContext());

        Assert.Equal(PgDatabaseStatsCollector.Instance.PayloadColumns.Count, writer.Values.Count);
        Assert.Null(writer.Values[0]);          // database_name — the shared-relations row
        Assert.Equal(10L, writer.Values[1]);    // xact_commit
        Assert.Equal(4L, writer.Values[5]);     // temp_files
        Assert.Equal(5_000L, writer.Values[6]); // temp_bytes
        Assert.Equal(2L, writer.Values[7]);     // deadlocks
        Assert.Equal(reset, writer.Values[8]);
        Assert.Equal(41, writer.Values[9]);     // numbackends (V133)
        Assert.Equal(5L, writer.Values[10]);    // conflicts (V367)
        Assert.Equal(74L, writer.Values[16]);   // tup_deleted
        Assert.Equal(8.5, writer.Values[17]);   // session_time
        Assert.Equal(110L, writer.Values[20]);  // sessions
        Assert.Equal(14L, writer.Values[23]);   // sessions_killed
        Assert.Equal(150L, writer.Values[28]);  // parallel_workers_to_launch (V386)
        Assert.Equal(140L, writer.Values[29]);  // parallel_workers_launched
        Assert.Equal(started, writer.Values[30]); // postmaster_start_time, LAST
    }

    /// <summary>
    /// A pre-V133 shape or a row the engine reported without a backend count writes NULL, never 0, in the
    /// tenth slot: zero connections is a measurement and "not sampled" is not (V133, #3691).
    /// </summary>
    [Fact]
    public void WritesANullNumbackendsAsNull()
    {
        var writer = new RecordingCollectorRowWriter();

        PgDatabaseStatsCollector.Instance.WritePayload(
            new PgDatabaseStatsCollector.Row("appdb", 1, 0, 2, 3, 0, 0, 0, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
            writer,
            MakeContext());

        Assert.Equal(31, writer.Values.Count);
        Assert.Null(writer.Values[9]);
        Assert.All(writer.Values.Skip(10), Assert.Null);
    }

    [Fact]
    public void RegisteredInBothTheCatalogAndTheSchedule()
    {
        Assert.Contains(CollectorCatalog.All, d => d.Name == "pg_database_stats");

        var schedule = CollectorScheduleDefaults.All["pg_database_stats"];

        /* Per-minute is affordable because pg_stat_database is cluster-wide — one query on the connection
           the collector already holds, returning one row per database. The cadence is also the value: a
           spill correlated to the minute names the deploy or the job that caused it. */
        Assert.Equal(1, schedule.FrequencyMinutes);
        Assert.Equal(30, schedule.RetentionDays);
        Assert.True(schedule.DefaultEnabled);
    }

    /// <summary>
    /// The capability vocabulary has a noun phrase for this collector, so a SQL Server target asked
    /// get_pg_database_stats is told what it does not collect rather than "the data this read is served
    /// from", which explains nothing.
    /// </summary>
    [Fact]
    public void TheCapabilityMessageNamesWhatIsNotCollected()
    {
        var message = CollectorEngineCapability.NotCollectedMessage(
            "sql-01", CollectorEngineCapability.UnknownEngineEdition, MonitoredEngineKind.SqlServer, "pg_database_stats", awsRdsKind: AwsRdsKind.None);

        Assert.NotNull(message);
        Assert.Contains("pg_stat_database", message, StringComparison.Ordinal);
        Assert.Contains("temp-file spills", message, StringComparison.Ordinal);
        Assert.DoesNotContain("the data this read is served from", message, StringComparison.Ordinal);
    }
}
