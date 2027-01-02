/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Pins the autovacuum collector: the per-table threshold computation that makes a dead-tuple count
/// mean something, the reloptions overrides it honours, the version gating that keeps the row shape
/// constant, and the activity filter — including the append-only case the filter must NOT drop.
/// </summary>
[Trait("Stage", "Guard")]
public class PgAutovacuumStatsCollectorDefinitionTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    private static CollectorContext MakeContext(
        int major = 17, string? database = "appdb", ICollectorDeltaCalculator? deltas = null)
        => new()
        {
            ServerId = 42,
            ServerName = "pg-target",
            CollectionTime = new DateTime(2026, 8, 11, 12, 0, 0, DateTimeKind.Utc),
            Deltas = deltas ?? s_deltas,
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = major,
            },
            ExcludedDatabases = Array.Empty<string>(),
            CurrentDatabaseName = database,
        };

    [Fact]
    public void Identity_Pinned()
    {
        Assert.Equal("pg_autovacuum_stats", PgAutovacuumStatsCollector.Instance.Name);
        Assert.Equal("pg_autovacuum_stats", PgAutovacuumStatsCollector.Instance.TargetTable);
        Assert.Equal(CollectorTargetEngine.PostgreSql, PgAutovacuumStatsCollector.Instance.TargetEngine);
    }

    [Fact]
    public void AppliesToAnyPostgresWriterButNeverSqlServer()
    {
        Assert.True(PgAutovacuumStatsCollector.Instance.AppliesTo(
            new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAurora = false }));
        Assert.False(CollectorCatalog.AppliesTo(
            PgAutovacuumStatsCollector.Instance, new CollectorTargetInfo()));
    }

    /// <summary>
    /// Writers only, and NOT because the view is unreadable on a standby — it reads fine and reports all
    /// zeros. Measured on Aurora 17.7, same cluster and database and 15 tables: the writer reported
    /// 13,654,458 dead tuples and 150,790,506 live tuples where the reader reported 0 for every one of
    /// n_dead_tup, n_mod_since_analyze, n_ins_since_vacuum and n_live_tup.
    /// <para>Ungated, a reader would yield zero rows, the activity filter would read that as "nothing has
    /// pending work", and the tool would report perfect autovacuum health for a cluster 13 million dead
    /// tuples behind. That false negative is the reason this gate exists.</para>
    /// </summary>
    [Fact]
    public void DoesNotRunOnAStandbyWhereEveryCounterReadsZero()
    {
        var reader = new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.PostgreSql,
            IsAurora = true,
            IsInRecovery = true,
        };

        Assert.False(PgAutovacuumStatsCollector.Instance.AppliesTo(reader));
        Assert.False(CollectorCatalog.AppliesTo(PgAutovacuumStatsCollector.Instance, reader));

        /* The engine gate is a separate concern and must still agree it is a Postgres collector — a
           reader is skipped for the RECOVERY reason, not because it stopped being PostgreSQL. */
        Assert.True(CollectorCatalog.EngineMatches(PgAutovacuumStatsCollector.Instance.Name, reader));
    }

    /// <summary>
    /// pg_stat_user_tables is scoped to the connected database and PostgreSQL has no cross-database
    /// read, so this must fan out on EVERY target — unlike the SQL Server collectors, where per-database
    /// is an Azure-only shape.
    /// </summary>
    [Fact]
    public void AlwaysRunsPerDatabase()
    {
        Assert.True(PgAutovacuumStatsCollector.Instance.RunsPerDatabase(
            new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql }));
        Assert.True(PgAutovacuumStatsCollector.Instance.RunsPerDatabase(
            new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAurora = true }));
    }

    /// <summary>A table with autovacuum switched off is its own finding, so the flag must be read — and read
    /// through the boolean input function, not a string compare (#3691 lane 36's bug). <c>pg_options_to_table</c>
    /// returns the reloption literal as typed, so <c>WITH (autovacuum_enabled = off)</c> — the docs' own spelling —
    /// stores <c>off</c>, and <c>lower(option_value) = 'false'</c> read every such table as enabled
    /// (<c>autovacuum_disabled = f</c> on all 47 rows of a live PostgreSQL 18 table with autovacuum off).
    /// <c>NOT option_value::boolean</c> accepts exactly the set the server accepted when it validated the option.
    /// Pinned in BOTH places the flag is computed — the projected column and the activity filter's keep clause —
    /// because the old text was wrong in both and fixing one would have kept the table out of the rows while
    /// the column said it was disabled.</summary>
    [Fact]
    public void DetectsAutovacuumDisabledPerTable_ThroughTheBooleanCast_NotAStringCompare()
    {
        var sql = PgAutovacuumStatsCollector.Instance.BuildQuery(MakeContext()).Text;

        Assert.Contains("'autovacuum_enabled'", sql, StringComparison.Ordinal);
        Assert.Equal(2, System.Text.RegularExpressions.Regex.Matches(sql, @"SELECT NOT option_value::boolean FROM pg_options_to_table\(c\.reloptions\)\s+WHERE option_name = 'autovacuum_enabled'").Count);
        Assert.DoesNotContain("= 'false'", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The insert-only path is PG13+, substituted with -1 on older majors so the row shape is constant.
    /// A version-conditional COLUMN COUNT would change the table shape mid-fleet.
    /// </summary>
    [Fact]
    public void GatesTheInsertOnlyPathByVersionWithoutChangingShape()
    {
        var pg17 = PgAutovacuumStatsCollector.Instance.BuildQuery(MakeContext(17)).Text;
        var pg12 = PgAutovacuumStatsCollector.Instance.BuildQuery(MakeContext(12)).Text;

        Assert.Contains("t.n_ins_since_vacuum", pg17, StringComparison.Ordinal);
        Assert.Contains("autovacuum_vacuum_insert_threshold", pg17, StringComparison.Ordinal);

        Assert.DoesNotContain("n_ins_since_vacuum", pg12, StringComparison.Ordinal);
        Assert.DoesNotContain("autovacuum_vacuum_insert_threshold", pg12, StringComparison.Ordinal);

        /* #12135: PG14 adds the partitioned parent half, so the shape is compared on the majors that differ only by the insert path. */
        var pg13 = PgAutovacuumStatsCollector.Instance.BuildQuery(MakeContext(13)).Text;
        Assert.Equal(pg13.Split(" AS ").Length, pg12.Split(" AS ").Length);
        Assert.Contains("pg_partition_tree", pg17, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_partition_tree", pg13, StringComparison.Ordinal);
    }

    [Fact]
    public void PayloadColumns_CountAndKeyTypes_Pinned()
    {
        var columns = PgAutovacuumStatsCollector.Instance.PayloadColumns;

        Assert.Equal(23, columns.Count);
        Assert.Equal("is_partitioned_parent", columns[20].Name);   // #12135, V381
        Assert.Equal("database_name", columns[0].Name);
        Assert.Equal("dead_tuples", columns[4].Name);
        Assert.Equal("vacuum_threshold", columns[7].Name);
        Assert.Equal(CollectorColumnType.Boolean, columns[10].Type);   // autovacuum_disabled
        Assert.Equal(CollectorColumnType.Timestamp, columns[12].Type); // last_vacuum
    }

    /// <summary>
    /// database_name comes from the per-database loop's connection, not the result set: pg_stat_user_tables
    /// shows only the connected database, so the connection IS the authoritative answer. A row written with
    /// no database context would be unattributable.
    /// </summary>
    [Fact]
    public void StampsTheDatabaseFromTheConnectionNotThePayload()
    {
        var writer = new RecordingCollectorRowWriter();

        PgAutovacuumStatsCollector.Instance.WritePayload(
            new PgAutovacuumStatsCollector.Row(
                "public", "orders", 1_000_000, 250_000, 40_000, 0, 200_050, -1, 100_025, false,
                8_589_934_592, null, new DateTime(2026, 8, 11, 6, 0, 0), null, null, 0, 12, 0, 9),
            writer,
            MakeContext(database: "warehouse"));

        Assert.Equal("warehouse", writer.Values[0]);
        Assert.Equal("public", writer.Values[1]);
        Assert.Equal("orders", writer.Values[2]);
    }

    /// <summary>
    /// The reading the collector exists to enable, end to end: dead tuples well past this table's own
    /// threshold, with autovacuum having last run hours ago.
    /// </summary>
    [Fact]
    public async Task ReadsATableThatIsPastItsOwnThreshold()
    {
        var reader = new FakeCollectorDataReader(
            new object[]
            {
                "public", "orders", 1_000_000L, 250_000L, 40_000L, 0L,
                200_050L, -1L, 100_025L, false, 8_589_934_592L,
                DBNull.Value, new DateTime(2026, 8, 11, 6, 0, 0, DateTimeKind.Unspecified),
                DBNull.Value, DBNull.Value, 0L, 12L, 0L, 9L,
                false, DBNull.Value, DBNull.Value,
            });

        var rows = await PgAutovacuumStatsCollector.Instance.ReadAsync(reader, MakeContext(), CancellationToken.None);

        var table = Assert.Single(rows);
        Assert.Equal(250_000L, table.DeadTuples);
        Assert.Equal(200_050L, table.VacuumThreshold);
        Assert.True(table.DeadTuples > table.VacuumThreshold);
        Assert.Equal(-1L, table.InsertVacuumThreshold);   // pre-13 sentinel, shape preserved
        Assert.NotNull(table.LastAutovacuum);
        Assert.Null(table.LastVacuum);                    // never manually vacuumed
    }

    /// <summary>A clean, quiet database yields no rows — that is the healthy case, not a failure.</summary>
    [Fact]
    public async Task NoTablesWithPendingWorkYieldsNoRows()
    {
        var rows = await PgAutovacuumStatsCollector.Instance.ReadAsync(
            new FakeCollectorDataReader(), MakeContext(), CancellationToken.None);

        Assert.Empty(rows);
    }

    /// <summary>
    /// Levels and lifetime counts read against a threshold — no deltas. The useful reading is how far past
    /// the line a table is now, and the timestamps say when maintenance last ran without any arithmetic.
    /// </summary>
    [Fact]
    public void TakesNoDeltas()
    {
        var deltas = new RecordingCollectorDeltaCalculator();

        PgAutovacuumStatsCollector.Instance.WritePayload(
            new PgAutovacuumStatsCollector.Row(
                "public", "t", 1, 1, 0, 0, 50, -1, 50, false, 8192, null, null, null, null, 0, 0, 0, 0),
            new RecordingCollectorRowWriter(),
            MakeContext(deltas: deltas));

        Assert.Empty(deltas.Calls);
    }

    [Fact]
    public void RegisteredInBothTheCatalogAndTheSchedule()
    {
        Assert.Contains(CollectorCatalog.All, d => d.Name == "pg_autovacuum_stats");

        var schedule = CollectorScheduleDefaults.All["pg_autovacuum_stats"];

        /* Hourly, not per-minute: this is a per-database fan-out, and on PostgreSQL that means one
           CONNECTION per database per cycle. */
        Assert.Equal(60, schedule.FrequencyMinutes);
        Assert.Equal(90, schedule.RetentionDays);
        Assert.True(schedule.DefaultEnabled);
    }
}
