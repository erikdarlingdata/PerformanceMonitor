/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Records every payload value in order.</summary>
internal sealed class ResourceGovernorRecordingWriter : ICollectorRowWriter
{
    public List<object?> Values { get; } = new();

    private ICollectorRowWriter Add(object? value)
    {
        Values.Add(value);
        return this;
    }

    public ICollectorRowWriter Value(string? value) => Add(value);
    public ICollectorRowWriter Value(long value) => Add(value);
    public ICollectorRowWriter Value(long? value) => Add(value);
    public ICollectorRowWriter Value(int value) => Add(value);
    public ICollectorRowWriter Value(int? value) => Add(value);
    public ICollectorRowWriter Value(short value) => Add(value);
    public ICollectorRowWriter Value(short? value) => Add(value);
    public ICollectorRowWriter Value(double value) => Add(value);
    public ICollectorRowWriter Value(double? value) => Add(value);
    public ICollectorRowWriter Value(decimal value) => Add(value);
    public ICollectorRowWriter Value(decimal? value) => Add(value);
    public ICollectorRowWriter Value(bool value) => Add(value);
    public ICollectorRowWriter Value(bool? value) => Add(value);
    public ICollectorRowWriter Value(DateTime value) => Add(value);
    public ICollectorRowWriter Value(DateTime? value) => Add(value);
    public ICollectorRowWriter NullValue() => Add(null);
}

/// <summary>
/// The resource_governor_stats collector (#10539): its deltas through the real <see cref="CollectorDeltaCalculator"/> across a statistics
/// reset, an instance restart, a group or pool created or dropped between runs, a group re-created under a reused id and a store write that
/// fails after the payload is built, its engine split, and its rung.
/// </summary>
public sealed class ResourceGovernorStatsCollectorTests
{
    private static readonly DateTime T0 = new(2026, 12, 7, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Epoch1 = new(2026, 12, 1, 8, 0, 0);
    private static readonly DateTime Epoch2 = new(2026, 12, 7, 12, 2, 0);

    /// <summary>The ordinals of the four columns the collector adds, at the end of the payload.</summary>
    private const int DeltaCpu = 26;
    private const int DeltaRequests = 27;
    private const int DeltaPoolCpu = 28;
    private const int Interval = 29;

    private static CollectorContext Context(ICollectorDeltaCalculator deltas, DateTime time) => new()
    {
        ServerId = 7,
        ServerName = "example-sql-01",
        CollectionTime = time,
        Deltas = deltas,
        Target = new CollectorTargetInfo(),
    };

    private sealed record Group(int Id, string Name, DateTime Epoch, long CpuMs, long Requests, int PoolId = 2, string PoolName = "default", DateTime? PoolEpoch = null, long PoolCpuMs = 0);

    /// <summary>One run: builds the rows the way the read does (one <see cref="ResourceGovernorStatsCollector.PoolCounter"/> per pool and epoch) and writes each.</summary>
    private static List<List<object?>> Run(ICollectorDeltaCalculator deltas, DateTime time, params Group[] groups)
    {
        var context = Context(deltas, time);
        var pools = new Dictionary<(int, string, DateTime), ResourceGovernorStatsCollector.PoolCounter>();
        var written = new List<List<object?>>();
        foreach (var g in groups)
        {
            var poolEpoch = g.PoolEpoch ?? g.Epoch;
            if (!pools.TryGetValue((g.PoolId, g.PoolName, poolEpoch), out var pool))
            {
                pool = new ResourceGovernorStatsCollector.PoolCounter(g.PoolId, g.PoolName, poolEpoch, g.PoolCpuMs == 0 ? g.CpuMs : g.PoolCpuMs);
                pools[(g.PoolId, g.PoolName, poolEpoch)] = pool;
            }

            var row = new ResourceGovernorStatsCollector.Row(
                g.Id, g.Name, g.PoolId, g.Epoch, g.CpuMs, g.Requests, 0, 0, 1, 0, 0, "MEDIUM", 0, 0, 0, pool, 0, 100, 100, 1024, 512, 0, true, 0, 12.5);
            var writer = new ResourceGovernorRecordingWriter();
            ResourceGovernorStatsCollector.Instance.WritePayload(row, writer, context);
            Assert.Equal(ResourceGovernorStatsCollector.Instance.PayloadColumns.Count, writer.Values.Count);
            written.Add(writer.Values);
        }

        return written;
    }

    private static void AssertBaseline(List<object?> row)
    {
        Assert.Equal(0L, row[DeltaCpu]);
        Assert.Equal(0L, row[DeltaRequests]);
        Assert.Equal(0, row[Interval]);
    }

    [Fact]
    public void TheFirstSightingIsABaselineAndTheSameEpochGivesTheIntervalDelta()
    {
        var deltas = new CollectorDeltaCalculator();
        AssertBaseline(Run(deltas, T0, new Group(2, "default", Epoch1, 10_000, 500))[0]);

        var second = Run(deltas, T0.AddMinutes(5), new Group(2, "default", Epoch1, 13_000, 560))[0];
        Assert.Equal(3_000L, second[DeltaCpu]);
        Assert.Equal(60L, second[DeltaRequests]);
        Assert.Equal(300, second[Interval]);
    }

    [Fact]
    public void AStatisticsResetWritesABaselineNeverANegativeDelta()
    {
        var deltas = new CollectorDeltaCalculator();
        Run(deltas, T0, new Group(2, "default", Epoch1, 10_000, 500));

        /* ALTER RESOURCE GOVERNOR RESET STATISTICS: a new statistics_start_time and the counters from zero. */
        var reset = Run(deltas, T0.AddMinutes(5), new Group(2, "default", Epoch2, 40, 3))[0];
        AssertBaseline(reset);

        var after = Run(deltas, T0.AddMinutes(10), new Group(2, "default", Epoch2, 1_040, 13))[0];
        Assert.Equal(1_000L, after[DeltaCpu]);
        Assert.Equal(300, after[Interval]);
    }

    [Fact]
    public void AnInstanceRestartWhoseCountersPassTheOldOnesIsStillABaseline()
    {
        var deltas = new CollectorDeltaCalculator();
        Run(deltas, T0, new Group(2, "default", Epoch1, 10_000, 500));

        /* The engine restarted between runs and the new counters already read higher than the old ones. Only the epoch tells them apart. */
        var restart = Run(deltas, T0.AddMinutes(5), new Group(2, "default", Epoch2, 25_000, 900))[0];
        AssertBaseline(restart);
        Assert.Equal(0L, restart[DeltaPoolCpu]);
    }

    [Fact]
    public void ACounterThatDropsUnderOneEpochIsABaseline()
    {
        var deltas = new CollectorDeltaCalculator();
        Run(deltas, T0, new Group(2, "default", Epoch1, 10_000, 500));
        AssertBaseline(Run(deltas, T0.AddMinutes(5), new Group(2, "default", Epoch1, 9_000, 400))[0]);
    }

    [Fact]
    public void AGroupCreatedBetweenRunsIsABaselineAndADroppedOneLeavesTheOthersAlone()
    {
        var deltas = new CollectorDeltaCalculator();
        Run(deltas, T0, new Group(2, "default", Epoch1, 10_000, 500, PoolCpuMs: 30_000), new Group(256, "reports", Epoch1, 20_000, 50, PoolCpuMs: 30_000));

        /* "reports" is dropped and "etl" created in the same pool between the runs. */
        var rows = Run(
            deltas,
            T0.AddMinutes(5),
            new Group(2, "default", Epoch1, 11_000, 510, PoolCpuMs: 31_500),
            new Group(257, "etl", Epoch2, 500, 2, PoolCpuMs: 31_500, PoolEpoch: Epoch1));
        Assert.Equal(1_000L, rows[0][DeltaCpu]);
        Assert.Equal(300, rows[0][Interval]);
        AssertBaseline(rows[1]);
    }

    [Fact]
    public void AGroupReCreatedUnderAReusedIdIsANewSeries()
    {
        var deltas = new CollectorDeltaCalculator();
        Run(deltas, T0, new Group(256, "reports", Epoch1, 20_000, 50));

        /* "reports" is dropped and "etl" created, and the engine hands it the freed id 256 under the same epoch. */
        var reused = Run(deltas, T0.AddMinutes(5), new Group(256, "etl", Epoch1, 26_000, 70))[0];
        AssertBaseline(reused);
    }

    [Fact]
    public void TwoGroupsInOnePoolCarryThePoolDeltaOnce()
    {
        var deltas = new CollectorDeltaCalculator();
        Run(deltas, T0, new Group(256, "reports", Epoch1, 20_000, 50, PoolId: 3, PoolName: "tenants", PoolCpuMs: 50_000), new Group(257, "etl", Epoch1, 30_000, 60, PoolId: 3, PoolName: "tenants", PoolCpuMs: 50_000));
        var rows = Run(deltas, T0.AddMinutes(5), new Group(256, "reports", Epoch1, 21_000, 55, PoolId: 3, PoolName: "tenants", PoolCpuMs: 53_000), new Group(257, "etl", Epoch1, 32_000, 66, PoolId: 3, PoolName: "tenants", PoolCpuMs: 53_000));

        Assert.Equal(3_000L, rows[0][DeltaPoolCpu]);
        Assert.Equal(3_000L, rows[1][DeltaPoolCpu]);
        Assert.Equal(300, rows[0][Interval]);
        Assert.Equal(300, rows[1][Interval]);
        Assert.Equal(1_000L, rows[0][DeltaCpu]);
        Assert.Equal(2_000L, rows[1][DeltaCpu]);
    }

    [Fact]
    public void AGapPastAnHourIsABaseline()
    {
        var deltas = new CollectorDeltaCalculator();
        Run(deltas, T0, new Group(2, "default", Epoch1, 10_000, 500));
        AssertBaseline(Run(deltas, T0.AddSeconds(CollectorDeltaCalculator.DefaultMaxGapSeconds + 60), new Group(2, "default", Epoch1, 13_000, 560))[0]);
    }

    [Fact]
    public async Task TheReadMapsNullableColumnsAndSharesOnePoolCounterPerPool()
    {
        using var table = new DataTable();
        foreach (var column in ResourceGovernorStatsCollector.Instance.PayloadColumns.Take(26))
        {
            var type = column.Type switch
            {
                CollectorColumnType.Integer => typeof(int),
                CollectorColumnType.BigInt => typeof(long),
                CollectorColumnType.Timestamp => typeof(DateTime),
                CollectorColumnType.Boolean => typeof(bool),
                _ => typeof(string),
            };
            table.Columns.Add(column.Name, type);
        }

        table.Columns.Add("request_max_memory_grant_percent", typeof(double));

        object?[] Values(int groupId, string name, object? importance) => new object?[]
        {
            groupId, name, 2, Epoch1, 100L, 10L, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, importance ?? DBNull.Value,
            DBNull.Value, DBNull.Value, DBNull.Value, "default", Epoch1, 900L, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value,
            DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value,
        };

        table.Rows.Add(Values(2, "default", "MEDIUM"));
        table.Rows.Add(Values(256, "reports", null));

        using var reader = table.CreateDataReader();
        var rows = await ResourceGovernorStatsCollector.Instance.ReadAsync(reader, Context(new CollectorDeltaCalculator(), T0), TestContext.Current.CancellationToken);

        Assert.Equal(2, rows.Count);
        Assert.Same(rows[0].Pool, rows[1].Pool);
        Assert.Equal(900L, rows[0].Pool.TotalCpuUsageMs);
        Assert.Null(rows[1].Importance);
        Assert.Null(rows[0].TotalQueuedRequestCount);
        Assert.Null(rows[0].ResourceGovernorEnabled);
        Assert.Null(rows[0].CapCpuPercent);
        Assert.Null(rows[0].RequestMaxMemoryGrantPercent);
    }

    /// <summary>
    /// #11042: the read maps the grant cap at its ordinal as a double, a fractional cap intact and a whole one from a server with only the
    /// integer column (which the statement converts to float) unchanged, and the payload carries it last, as read, never differenced.
    /// </summary>
    [Fact]
    public async Task TheReadCarriesTheGrantCapAsADoubleAndThePayloadWritesItLast()
    {
        using var table = ReadTable((2, "default", 2, "default", Epoch1, 1000, 10, 5000), (256, "reports", 2, "default", Epoch1, 2000, 20, 5000));
        table.Rows[0]["request_max_memory_grant_percent"] = 12.5;
        table.Rows[1]["request_max_memory_grant_percent"] = 25.0;

        var (_, written) = await ReadAndWriteAsync(new CollectorDeltaCalculator(), T0, table);

        var last = ResourceGovernorStatsCollector.Instance.PayloadColumns.Count - 1;
        Assert.Equal("request_max_memory_grant_percent", ResourceGovernorStatsCollector.Instance.PayloadColumns[last].Name);
        Assert.Equal(12.5, written[0][last]);
        Assert.Equal(25.0, written[1][last]);
    }

    /// <summary>#11042: a cap the server did not return is stored NULL, never 0, so a reader treats it as unknown.</summary>
    [Fact]
    public async Task AGrantCapTheServerDidNotReturnIsWrittenNull()
    {
        using var table = ReadTable((2, "default", 2, "default", Epoch1, 1000, 10, 5000));
        table.Rows[0]["request_max_memory_grant_percent"] = DBNull.Value;

        var (_, written) = await ReadAndWriteAsync(new CollectorDeltaCalculator(), T0, table);

        Assert.Null(written[0][ResourceGovernorStatsCollector.Instance.PayloadColumns.Count - 1]);
    }

    /// <summary>
    /// #11042: SQL Server 2019 and later and Managed Instance have the numeric column and an older server lacks it, so the statement differs by
    /// version, an unknown version takes the older server's statement (naming a missing column fails the batch), and the same engine gets the
    /// same statement however it is asked.
    /// </summary>
    [Fact]
    public void TheStatementReadsTheNumericCapOnlyWhereTheServerHasIt()
    {
        static string TextFor(CollectorTargetInfo target) => ResourceGovernorStatsCollector.Instance.BuildQuery(new CollectorContext
        {
            ServerId = 7,
            ServerName = "example-sql-01",
            CollectionTime = T0,
            Deltas = new CollectorDeltaCalculator(),
            Target = target,
        }).Text;

        var sql2017 = TextFor(new CollectorTargetInfo { SqlMajorVersion = 14 });
        var sql2019 = TextFor(new CollectorTargetInfo { SqlMajorVersion = 15 });
        Assert.NotEqual(sql2017, sql2019);
        Assert.Equal(sql2019, TextFor(new CollectorTargetInfo { SqlMajorVersion = 17 }));
        Assert.Equal(sql2017, TextFor(new CollectorTargetInfo { SqlMajorVersion = 13 }));
        Assert.Equal(sql2017, TextFor(new CollectorTargetInfo()));
        /* Managed Instance reports a low major version and carries the current engine. */
        Assert.Equal(sql2019, TextFor(new CollectorTargetInfo { IsAzureManagedInstance = true, SqlMajorVersion = 12 }));
    }

    /// <summary>A result set in the statement's 26 ordinals: one row per group, with its pool's id, name, epoch and CPU beside it.</summary>
    private static DataTable ReadTable(params (int GroupId, string Name, int PoolId, string PoolName, DateTime PoolEpoch, long CpuMs, long Requests, long PoolCpuMs)[] groups)
    {
        var table = new DataTable();
        foreach (var column in ResourceGovernorStatsCollector.Instance.PayloadColumns.Take(26))
        {
            var type = column.Type switch
            {
                CollectorColumnType.Integer => typeof(int),
                CollectorColumnType.BigInt => typeof(long),
                CollectorColumnType.Timestamp => typeof(DateTime),
                CollectorColumnType.Boolean => typeof(bool),
                _ => typeof(string),
            };
            table.Columns.Add(column.Name, type);
        }

        table.Columns.Add("request_max_memory_grant_percent", typeof(double));

        foreach (var g in groups)
        {
            table.Rows.Add(
                g.GroupId, g.Name, g.PoolId, Epoch1, g.CpuMs, g.Requests, 0L, 0L, 1, 0, 0, "MEDIUM", 0, 0, 0,
                g.PoolName, g.PoolEpoch, g.PoolCpuMs, 0, 100, 100, 1024L, 512L, 0L, true, 0, 25.0);
        }

        return table;
    }

    /// <summary>One run through the real read and write: the rows <c>ReadAsync</c> returns (the host's rollback handle) and every row's payload.</summary>
    private static async Task<(IBaselineRollback? Rows, List<List<object?>> Written)> ReadAndWriteAsync(CollectorDeltaCalculator deltas, DateTime time, DataTable table)
    {
        var context = Context(deltas, time);
        using var reader = table.CreateDataReader();
        var rows = await ResourceGovernorStatsCollector.Instance.ReadAsync(reader, context, TestContext.Current.CancellationToken);
        var written = new List<List<object?>>();
        foreach (var row in rows)
        {
            var writer = new ResourceGovernorRecordingWriter();
            ResourceGovernorStatsCollector.Instance.WritePayload(row, writer, context);
            written.Add(writer.Values);
        }

        return (rows as IBaselineRollback, written);
    }

    [Fact]
    public async Task AStoreWriteThatFailsAfterThePayloadIsBuiltPutsBackTheGroupAndThePoolBaselines()
    {
        /* Pool 2 has one group and pool 3 two, so a pool counter shared by two rows is put back once. */
        DataTable Pass(long step) => ReadTable(
            (2, "default", 2, "default", Epoch1, 10_000 + step, 500 + step, 30_000 + 3 * step),
            (256, "reports", 3, "tenants", Epoch2, 20_000 + 2 * step, 50 + step, 50_000 + 5 * step),
            (257, "etl", 3, "tenants", Epoch2, 30_000 + 3 * step, 60 + step, 50_000 + 5 * step));

        var deltas = new CollectorDeltaCalculator();
        using (var first = Pass(0))
        {
            await ReadAndWriteAsync(deltas, T0, first);
        }

        /* The second pass builds every payload, then the store write fails and the host rolls the rows back. */
        using (var second = Pass(100))
        {
            var failed = await ReadAndWriteAsync(deltas, T0.AddMinutes(5), second);
            Assert.Equal(500L, failed.Written[1][DeltaPoolCpu]);
            Assert.Equal(300, failed.Written[1][Interval]);
            Assert.NotNull(failed.Rows);
            failed.Rows!.RollBackBaselines();
        }

        using var third = Pass(250);
        var next = (await ReadAndWriteAsync(deltas, T0.AddMinutes(10), third)).Written;

        /* The same deltas as a calculator that never saw the failed pass. */
        var control = new CollectorDeltaCalculator();
        using (var controlFirst = Pass(0))
        {
            await ReadAndWriteAsync(control, T0, controlFirst);
        }

        using var controlThird = Pass(250);
        var expected = (await ReadAndWriteAsync(control, T0.AddMinutes(10), controlThird)).Written;

        for (var i = 0; i < expected.Count; i++)
        {
            Assert.Equal(expected[i][DeltaCpu], next[i][DeltaCpu]);
            Assert.Equal(expected[i][DeltaRequests], next[i][DeltaRequests]);
            Assert.Equal(expected[i][DeltaPoolCpu], next[i][DeltaPoolCpu]);
            Assert.Equal(expected[i][Interval], next[i][Interval]);
        }

        Assert.Equal(250L, next[0][DeltaCpu]);
        Assert.Equal(750L, next[0][DeltaPoolCpu]);
        Assert.Equal(1_250L, next[1][DeltaPoolCpu]);
        Assert.Equal(1_250L, next[2][DeltaPoolCpu]);
        Assert.All(next, r => Assert.Equal(600, r[Interval]));
    }

    [Fact]
    public void ItRunsOnSqlServerManagedInstanceAndRdsButNotAzureSqlDatabaseOrPostgres()
    {
        var definition = ResourceGovernorStatsCollector.Instance;
        Assert.True(CollectorCatalog.AppliesTo(definition, new CollectorTargetInfo()));
        Assert.True(CollectorCatalog.AppliesTo(definition, new CollectorTargetInfo { IsAzureSqlDb = false, IsAwsRds = true }));
        Assert.False(CollectorCatalog.AppliesTo(definition, new CollectorTargetInfo { IsAzureSqlDb = true }));

        /* Engine edition 8 is Managed Instance, 5 Azure SQL Database, 3 boxed Enterprise. */
        Assert.True(CollectorEngineCapability.IsCollectedOnEngineEdition("resource_governor_stats", 8));
        Assert.True(CollectorEngineCapability.IsCollectedOnEngineEdition("resource_governor_stats", 3));
        Assert.False(CollectorEngineCapability.IsCollectedOnEngineEdition("resource_governor_stats", 5));
        Assert.False(CollectorEngineCapability.IsCollectedOnEngineKind("resource_governor_stats", MonitoredEngineKind.Postgres));

        var azure = CollectorEngineCapability.NotCollectedMessage("example-sql-01", 5, null, "resource_governor_stats", AwsRdsKind.None);
        Assert.NotNull(azure);
        Assert.NotNull(CollectorEngineCapability.NotCollectedMessage("example-pg-01", 0, MonitoredEngineKind.Postgres, "resource_governor_stats", AwsRdsKind.None));
        Assert.Null(CollectorEngineCapability.NotCollectedMessage("example-sql-01", 8, null, "resource_governor_stats", AwsRdsKind.None));
        Assert.Null(CollectorEngineCapability.NotCollectedMessage("example-sql-01", 3, null, "resource_governor_stats", AwsRdsKind.Rds));
        Assert.Null(CollectorEngineCapability.NotCollectedMessage("example-sql-01", 2, null, "resource_governor_stats", AwsRdsKind.RdsWebOrExpress));
    }

    [Fact]
    public void ItIsADeltaFamilyOnAFiveMinuteThirtyDayDefault()
    {
        Assert.True(CollectorDeltaCalculator.IsDeltaFamily("resource_governor_stats"));
        var schedule = CollectorScheduleDefaults.All["resource_governor_stats"];
        Assert.Equal(5, schedule.FrequencyMinutes);
        Assert.Equal(30, schedule.RetentionDays);
        Assert.Null(CollectorDeltaCalculator.DeltaFrequencyError("resource_governor_stats", schedule.FrequencyMinutes));
        Assert.NotNull(CollectorDeltaCalculator.DeltaFrequencyError("resource_governor_stats", CollectorDeltaCalculator.MaxDeltaFrequencyMinutes + 1));
    }

    [Fact]
    public void TheRungIsRegisteredAtItsVersionWithTheGeneratedTable()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == ResourceGovernorStatsTable.Version);
        Assert.Equal("resource-governor-stats", rung.Name);
        Assert.Equal(ResourceGovernorStatsTable.MigrationSql, rung.Sql);
    }
}
