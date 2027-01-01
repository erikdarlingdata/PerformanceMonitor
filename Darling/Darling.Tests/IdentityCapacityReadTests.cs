/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Numerics;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6875 part 2: the time-to-exhaustion arithmetic and the bands, pure. The rate is identity values issued per day toward the end the
/// increment moves to, from a column's oldest and newest stored value. Nothing is reported when there is nothing to divide.
/// </summary>
public sealed class IdentityExhaustionTests
{
    private static readonly DateTime T0 = new(2026, 10, 1, 0, 0, 0, DateTimeKind.Unspecified);

    private static IdentityExhaustion? Estimate(string type, int precision, BigInteger seed, BigInteger increment, BigInteger? oldValue, BigInteger? newValue, double days = 10) =>
        IdentityCapacityMath.EstimateExhaustion(type, precision, seed, increment, oldValue, T0, newValue, T0.AddDays(days));

    [Fact]
    public void AnIntColumnFillingTowardTheMaximum_GivesTheRate_AndTheDaysForWhatIsLeft()
    {
        var result = Estimate("int", 10, 1, 1, 1_000_000_000, 1_100_000_000);

        Assert.NotNull(result);
        Assert.Equal(10_000_000d, result.Value.StepsPerDay, 3);
        /* Used 1,100,000,000 of 2,147,483,647: 1,047,483,647 left, at 10,000,000 a day. */
        Assert.Equal(104.7483647d, result.Value.DaysLeft, 3);
    }

    [Fact]
    public void ANegativeIncrement_CountsTowardTheMinimum()
    {
        var result = Estimate("smallint", 5, -1, -1, -10_000, -12_000, days: 2);

        Assert.NotNull(result);
        Assert.Equal(1_000d, result.Value.StepsPerDay, 3);
        /* 12,000 of 32,768 issued: 20,768 left at 1,000 a day. */
        Assert.Equal(20.768d, result.Value.DaysLeft, 3);
    }

    [Fact]
    public void AnIncrementOfTen_CountsValuesIssued_NotTheDistanceMoved()
    {
        var result = Estimate("int", 10, 0, 10, 1_000, 2_000, days: 1);

        Assert.NotNull(result);
        Assert.Equal(100d, result.Value.StepsPerDay, 3);
        /* Used 201 of 214,748,365, so 214,748,164 left at 100 a day. */
        Assert.Equal(2_147_481.64d, result.Value.DaysLeft, 2);
    }

    [Fact]
    public void ADecimalColumnNearTheTopOfThirtyEightDigits_StaysExact()
    {
        var tenTo37 = BigInteger.Pow(10, 37);
        var result = Estimate("decimal", 38, 1, 1, tenTo37, 2 * tenTo37, days: 1);

        Assert.NotNull(result);
        Assert.Equal(1e37, result.Value.StepsPerDay, 1e31);
        Assert.Equal(8d, result.Value.DaysLeft, 6);
    }

    [Fact]
    public void AFullColumn_HasZeroDaysLeft()
    {
        var result = Estimate("int", 10, 1, 1, 2_147_483_000, int.MaxValue);

        Assert.NotNull(result);
        Assert.Equal(0d, result.Value.DaysLeft);
        Assert.True(result.Value.StepsPerDay > 0);
    }

    [Theory]
    [InlineData(null, 1_000_000_000L, "no older sample")]
    [InlineData(1_000_000_000L, null, "no newer value")]
    [InlineData(1_000_000_000L, 1_000_000_000L, "the value did not move")]
    [InlineData(1_900_000_000L, 1_500_000_000L, "reseeded: the value moved backwards")]
    public void NothingToDivide_GivesNull(long? oldValue, long? newValue, string why)
    {
        Assert.True(Estimate("int", 10, 1, 1, oldValue, newValue) is null, why);
    }

    [Fact]
    public void ANegativeIncrementWhoseValueRose_MovedAwayFromTheEnd_GivesNull()
    {
        Assert.Null(Estimate("int", 10, -1, -1, -1_000_000, -500_000));
    }

    [Fact]
    public void OneSample_OrNoTimeBetweenSamples_GivesNull()
    {
        Assert.Null(IdentityCapacityMath.EstimateExhaustion("int", 10, 1, 1, 1_000, T0, 2_000, T0));
        Assert.Null(IdentityCapacityMath.EstimateExhaustion("int", 10, 1, 1, 1_000, T0.AddDays(1), 2_000, T0));
    }

    [Fact]
    public void ATypeWithNoCapacity_GivesNull()
    {
        Assert.Null(Estimate("varchar", 0, 1, 1, 1_000, 2_000));
    }

    [Theory]
    [InlineData(0d, "ok")]
    [InlineData(69.9999d, "ok")]
    [InlineData(70d, "warning")]
    [InlineData(89.9999d, "warning")]
    [InlineData(90d, "critical")]
    [InlineData(100d, "critical")]
    public void TheBand_StartsAtSeventyAndAtNinety(double percent, string band)
    {
        Assert.Equal(band, IdentityCapacityMath.Band(percent));
    }

    [Fact]
    public void AValueTheCollectorCouldNotStore_KeepsItsStoredPercent_AndIsNeverReadAsNothingUsed()
    {
        /* A decimal(38,0) value past a CLR decimal is stored NULL with an exact percent beside it. */
        var fact = new IdentityColumnFact("Db", "dbo", "Wide", "Id", "decimal", 38, null, 1, 1, 95.5, T0, null, T0);

        Assert.Equal(95.5, fact.PercentUsed);
        Assert.Equal("critical", fact.Band);
        Assert.Null(fact.ValuesRemaining);
        Assert.Null(fact.Exhaustion);
    }

    /// <summary>
    /// #8818: the issue's column, an int 67 percent used with about 17 days to exhaustion, read "ok" because only the percent was graded. It is
    /// warning on its days now, the reason says so, and a column with no rate keeps its percent grade alone.
    /// </summary>
    [Fact]
    public void AnIntColumn_With17DaysLeft_At67Percent_IsWarning_OnDays()
    {
        /* 1,443,000,000 of 2,147,483,647 issued, 120 million of them over the last 3 days (40 million a day): about 17.6 days left. */
        var fact = new IdentityColumnFact("Db", "dbo", "Orders", "Id", "int", 10, 1_443_000_000, 1, 1, null, T0, 1_323_000_000, T0.AddDays(-3));

        Assert.True(fact.PercentUsed < 70);
        Assert.InRange(fact.Exhaustion!.Value.DaysLeft, 16, 30);
        Assert.Equal("warning", fact.Band);
        Assert.Equal("days", fact.BandReason);

        var noRate = new IdentityColumnFact("Db", "dbo", "Orders", "Id", "int", 10, 1_443_000_000, 1, 1, null, T0, null, null);
        Assert.Equal("ok", noRate.Band);
        Assert.Null(noRate.BandReason);
    }

    [Theory]
    [InlineData(10, null, "ok", null)]
    [InlineData(10, 30.0, "ok", null)]
    [InlineData(10, 29.9, "warning", "days")]
    [InlineData(10, 7.0, "warning", "days")]
    [InlineData(10, 6.9, "critical", "days")]
    [InlineData(10, 0.0, "critical", "days")]
    [InlineData(70, null, "warning", "percent")]
    [InlineData(70, 400.0, "warning", "percent")]
    [InlineData(70, 10.0, "warning", "percent")]
    [InlineData(70, 3.0, "critical", "days")]
    [InlineData(90, 400.0, "critical", "percent")]
    [InlineData(90, 3.0, "critical", "percent")]
    [InlineData(95, 20.0, "critical", "percent")]
    public void TheBand_IsTheWorseOfThePercentGradeAndTheDaysGrade_AndNamesTheOneThatSetIt(double percent, double? days, string band, string? reason)
    {
        var graded = IdentityCapacityMath.Grade(percent, days);

        Assert.Equal(band, graded.Band);
        Assert.Equal(reason, graded.Reason);
    }

    [Fact]
    public void AMovedPercentBar_GradesThePercentOnly_TheDaysBarsStayWhereTheyAre()
    {
        Assert.Equal(new IdentityBand("ok", null), IdentityCapacityMath.Grade(80, 100, warningPercent: 85, criticalPercent: 95));
        Assert.Equal(new IdentityBand("warning", "percent"), IdentityCapacityMath.Grade(86, null, warningPercent: 85, criticalPercent: 95));
        Assert.Equal(new IdentityBand("critical", "days"), IdentityCapacityMath.Grade(20, 5, warningPercent: 85, criticalPercent: 95));
    }
}

/// <summary>
/// #6875 part 2: <c>get_identity_capacity</c> and its reader over a real store. Bands, a clean database read as clean, a database with no
/// scan read as not scanned, the rate from a column's own two samples, and a server with no capture yet.
/// </summary>
[Collection("live-postgres")]
public sealed class IdentityCapacityReadLiveTests
{
    private const string DataServer = "darling-identity-data";
    private const string CleanServer = "darling-identity-clean";
    private const string EmptyServer = "darling-identity-empty";
    private static readonly int DataId = ServerIdHelper.GetDeterministicHashCode(DataServer);
    private static readonly int CleanId = ServerIdHelper.GetDeterministicHashCode(CleanServer);
    private static readonly int EmptyId = ServerIdHelper.GetDeterministicHashCode(EmptyServer);
    private const string DisabledServer = "darling-identity-disabled";
    private const string PostgresServer = "darling-identity-pg";
    private static readonly int DisabledId = ServerIdHelper.GetDeterministicHashCode(DisabledServer);
    private static readonly int PostgresId = ServerIdHelper.GetDeterministicHashCode(PostgresServer);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");
    /* Npgsql leaves the password out of the ConnectionString read back from a data source or an opened connection, so what the body opens by connection string comes from the scratch store's own string. */
    private string _storeConnectionString = "";

    private async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the identity capacity read live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        _storeConnectionString = scratch.ConnectionString;
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, DataId, DataServer, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, CleanId, CleanServer, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, EmptyId, EmptyServer, ct);

        var bodySucceeded = false;
        try
        {
            await seed(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static Task Marker(NpgsqlConnection c, CancellationToken ct, int serverId, string server, string database, DateTime at) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name) VALUES ($1,$2,$3,$4,$5)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, server, database);

    private static Task Skip(NpgsqlConnection c, CancellationToken ct, string database, string reason, DateTime at) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name, skip_reason) VALUES ($1,$2,$3,$4,$5,$6)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), DataId, DataServer, database, reason);

    private static Task Column(
        NpgsqlConnection c, CancellationToken ct, string database, string table, string type, int precision, string last, string seed, string increment,
        double percent, DateTime at, int? serverId = null, string? server = null) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.identity_capacity
(collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name, data_type, type_precision, last_value, seed_value, increment_value, percent_used)
VALUES ($1,$2,$3,$4,$5,'dbo',$6,'Id',$7,$8,$9::numeric,$10::numeric,$11::numeric,$12)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId ?? DataId, server ?? DataServer, database, table, type, precision, last, seed, increment, percent);

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    /// <summary>
    /// #8571 item 2: the summary took its soonest exhaustion from the one column with a projection (5,415 days) while a column at
    /// 100 percent with no values left, and another with 109 left, had no projection and were skipped. A column with no values left
    /// is 0 days, and the summary counts the columns it could not project and says so.
    /// </summary>
    [Fact]
    public async Task SoonestExhaustion_IsZeroForAFullColumn_AndTheSummaryCountsColumnsWithoutAProjection()
    {
        var now = DateTime.UtcNow;
        var oldAt = now.AddDays(-4);
        var newAt = now.AddHours(-1);
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Sales", oldAt);
            await Column(c, ct, "Sales", "Filling", "int", 10, "1000000000", "1", "1", 46.6, oldAt);
            await Marker(c, ct, DataId, DataServer, "Sales", newAt);
            await Column(c, ct, "Sales", "Filling", "int", 10, "1100000000", "1", "1", 51.2, newAt);
            await Column(c, ct, "Sales", "Full", "int", 10, "2147483647", "1", "1", 100, newAt);
            await Column(c, ct, "Sales", "NearlyFull", "int", 10, "2147483538", "1", "1", 99.9999, newAt);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, null, 200, null, ct));
            var summary = root.GetProperty("summary");
            var columns = root.GetProperty("columns").EnumerateArray().ToDictionary(x => x.GetProperty("table").GetString()!);

            Assert.Equal("0", columns["Full"].GetProperty("values_remaining").GetString());
            Assert.Equal(JsonValueKind.Number, columns["Filling"].GetProperty("days_to_exhaustion").ValueKind);
            Assert.Equal(0, summary.GetProperty("soonest_exhaustion_days").GetDouble());
            Assert.Equal(2, summary.GetProperty("columns_without_projection").GetInt32());
            Assert.Contains("projection", summary.GetProperty("soonest_exhaustion_note").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task Bands_Rate_CleanMarker_AndTheUnscannedDatabase_ReadBackThroughTheReaderAndTheTool()
    {
        var now = DateTime.UtcNow;
        var oldAt = now.AddDays(-4);
        var newAt = now.AddHours(-1);
        await WithStoreAsync(async (c, ct) =>
        {
            /* Older scan. Sales: Audit (2.0e9 less 10e6), Reseeded (2.0e9, before a reseed), Gone (only here), Orders (below 70 percent). */
            await Marker(c, ct, DataId, DataServer, "Sales", oldAt);
            await Column(c, ct, "Sales", "Audit", "int", 10, "1990000000", "1", "1", 92.6, oldAt);
            await Column(c, ct, "Sales", "Reseeded", "int", 10, "2000000000", "1", "1", 93.1, oldAt);
            await Column(c, ct, "Sales", "Gone", "int", 10, "1700000000", "1", "1", 79.2, oldAt);
            await Column(c, ct, "Sales", "Orders", "int", 10, "1499000000", "1", "1", 69.8, oldAt);
            await Marker(c, ct, DataId, DataServer, "Clean", oldAt);
            await Marker(c, ct, DataId, DataServer, "Down", oldAt);
            await Column(c, ct, "Down", "Countdown", "smallint", 5, "-30000", "-1", "-1", 91.6, oldAt);
            /* Stale was scanned 40 days ago: outside the 7-day window, so not scanned in it. */
            await Marker(c, ct, DataId, DataServer, "Stale", now.AddDays(-40));

            /* Newest scan. Warm crossed 10 percent only now: one sample, no rate. */
            await Marker(c, ct, DataId, DataServer, "Sales", newAt);
            await Column(c, ct, "Sales", "Audit", "int", 10, "2000000000", "1", "1", 93.1, newAt);
            await Column(c, ct, "Sales", "Reseeded", "int", 10, "1950000000", "1", "1", 90.8, newAt);
            await Column(c, ct, "Sales", "Warm", "int", 10, "1600000000", "1", "1", 74.5, newAt);
            await Column(c, ct, "Sales", "Orders", "int", 10, "1500000000", "1", "1", 69.8, newAt);
            await Marker(c, ct, DataId, DataServer, "Clean", newAt);
            await Marker(c, ct, DataId, DataServer, "Down", newAt);
            await Column(c, ct, "Down", "Countdown", "smallint", 5, "-31000", "-1", "-1", 94.6, newAt);

            /* A server whose every scanned database is clean. */
            await Marker(c, ct, CleanId, CleanServer, "Quiet", newAt);
        }, async (postgres, ct) =>
        {
            var read = await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.All, now.AddHours(-168), now, 30, cancellationToken: ct);

            Assert.Equal(new[] { "Clean", "Down", "Sales" }, read.Databases.Select(d => d.DatabaseName).ToArray());
            Assert.Equal(
                new[] { "Countdown", "Audit", "Reseeded", "Warm", "Orders" },
                read.Columns.Select(f => f.TableName).ToArray());
            Assert.DoesNotContain(read.Columns, f => f.TableName == "Gone");

            var audit = read.Columns.Single(f => f.TableName == "Audit");
            Assert.Equal("critical", audit.Band);
            Assert.Equal(93.1, audit.PercentUsed!.Value, 1);
            Assert.Equal(new BigInteger(147_483_647), audit.ValuesRemaining);
            /* 10,000,000 values in the 3 days 23 hours between the samples. */
            var days = (newAt - oldAt).TotalDays;
            Assert.Equal(10_000_000 / days, audit.Exhaustion!.Value.StepsPerDay, 0);
            Assert.Equal(147_483_647 / (10_000_000 / days), audit.Exhaustion.Value.DaysLeft, 1);

            var down = read.Columns.Single(f => f.TableName == "Countdown");
            Assert.Equal("critical", down.Band);
            Assert.Equal(new BigInteger(32_768 - 31_000), down.ValuesRemaining);
            Assert.Equal(1_000 / days, down.Exhaustion!.Value.StepsPerDay, 0);

            Assert.Equal("critical", read.Columns.Single(f => f.TableName == "Reseeded").Band);
            Assert.Null(read.Columns.Single(f => f.TableName == "Reseeded").Exhaustion);
            Assert.Equal("warning", read.Columns.Single(f => f.TableName == "Warm").Band);
            Assert.Null(read.Columns.Single(f => f.TableName == "Warm").Exhaustion);
            Assert.Equal("ok", read.Columns.Single(f => f.TableName == "Orders").Band);

            var root = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, null, 200, null, ct));
            var summary = root.GetProperty("summary");
            Assert.Equal(3, summary.GetProperty("databases_scanned").GetInt32());
            Assert.Equal(5, summary.GetProperty("columns_above_10_percent").GetInt32());
            Assert.Equal(3, summary.GetProperty("critical").GetInt32());
            Assert.Equal(1, summary.GetProperty("warning").GetInt32());
            Assert.Equal("critical", summary.GetProperty("worst_band").GetString());
            var databases = root.GetProperty("databases").EnumerateArray().ToDictionary(d => d.GetProperty("database").GetString()!);
            Assert.Equal(0, databases["Clean"].GetProperty("columns_above_10_percent").GetInt32());
            Assert.True(databases["Clean"].GetProperty("scanned").GetBoolean());
            Assert.False(databases.ContainsKey("Stale"));
            var first = root.GetProperty("columns")[0];
            Assert.Equal("Countdown", first.GetProperty("table").GetString());
            Assert.Equal("1768", first.GetProperty("values_remaining").GetString());
            Assert.Equal(JsonValueKind.Number, first.GetProperty("days_to_exhaustion").ValueKind);
            Assert.Equal(JsonValueKind.Null, root.GetProperty("columns").EnumerateArray().Single(x => x.GetProperty("table").GetString() == "Warm").GetProperty("days_to_exhaustion").ValueKind);

            /* A database that was never scanned reads as not scanned, with its name in the answer. */
            var unscanned = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, "Unscanned", 200, null, ct));
            Assert.Equal("unavailable", unscanned.GetProperty("status").GetString());
            Assert.Contains("'Unscanned'", unscanned.GetProperty("message").GetString());

            /* A server whose databases are all clean. */
            var clean = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, CleanServer, 168, null, null, 200, null, ct));
            Assert.Equal("empty", clean.GetProperty("status").GetString());
            Assert.Equal(1, clean.GetProperty("summary").GetProperty("databases_scanned").GetInt32());

            /* A server with no capture yet. */
            var empty = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, EmptyServer, 168, null, null, 200, null, ct));
            Assert.Equal("unavailable", empty.GetProperty("status").GetString());
            Assert.Contains("identity_capacity", empty.GetProperty("message").GetString());
        });
    }

    [Fact]
    public async Task TheFleetCardField_CountsTheColumnsAtAWarningOrCriticalBar_InEachDatabasesNewestScanOnly_AndMatchesTheViewerCard()
    {
        var now = DateTime.UtcNow;
        var oldAt = now.AddDays(-3);
        var newAt = now.AddHours(-1);
        await WithStoreAsync(async (c, ct) =>
        {
            /* Orders was at 95 percent in the older scan and is at 60 in the newest (reseeded): only the newest scan counts. */
            await Marker(c, ct, DataId, DataServer, "Sales", oldAt);
            await Column(c, ct, "Sales", "Orders", "int", 10, "2040000000", "1", "1", 95.0, oldAt);
            await Marker(c, ct, DataId, DataServer, "Sales", newAt);
            await Column(c, ct, "Sales", "Orders", "int", 10, "1290000000", "1", "1", 60.0, newAt);
            await Column(c, ct, "Sales", "Warm", "int", 10, "1600000000", "1", "1", 74.5, newAt);
            await Column(c, ct, "Sales", "Audit", "int", 10, "2000000000", "1", "1", 93.1, newAt);
            /* A second database with a warning column, and a clean one. */
            await Marker(c, ct, DataId, DataServer, "Hr", newAt);
            await Column(c, ct, "Hr", "Leave", "int", 10, "1580000000", "1", "1", 73.6, newAt);
            await Marker(c, ct, DataId, DataServer, "Clean", newAt);
            /* The other server has a clean scan only. */
            await Marker(c, ct, CleanId, CleanServer, "Quiet", newAt);
            /* A server disabled after its last scan and one registered as PostgreSQL still hold rows in the window, with a critical column each:
               the card leaves both out (the enabled SQL Server filter). */
            foreach (var (id, name, set) in new[]
            {
                (DisabledId, DisabledServer, "is_enabled = FALSE"),
                (PostgresId, PostgresServer, "engine_kind = 'postgres'"),
            })
            {
                await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
                await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET " + set + " WHERE server_id = $1", id);
                await Marker(c, ct, id, name, "Sales", newAt);
                await Column(c, ct, "Sales", "Audit", "int", 10, "2000000000", "1", "1", 93.1, newAt, id, name);
            }
        }, async (postgres, ct) =>
        {
            var card = await DarlingFleetReader.ReadIdentityCapacityAsync(postgres, now, ct);

            var worst = Assert.Single(card);
            Assert.Equal(DataId, worst.Key);
            Assert.Equal("critical", worst.Value.WorstBand);
            Assert.Equal(3, worst.Value.ColumnsAtBar);
            Assert.DoesNotContain(CleanId, card.Keys);
            Assert.DoesNotContain(EmptyId, card.Keys);
            Assert.DoesNotContain(DisabledId, card.Keys);
            Assert.DoesNotContain(PostgresId, card.Keys);

            await using var viewer = new PerformanceMonitor.Darling.Viewer.ViewerDataService(_storeConnectionString);
            var viewerCard = await viewer.GetIdentityCapacityCardAsync(DataId, now, ct);
            Assert.Equal(worst.Value.WorstBand, viewerCard!.WorstBand);
            Assert.Equal(worst.Value.ColumnsAtBar, viewerCard.ColumnsAtBar);
            Assert.Null(await viewer.GetIdentityCapacityCardAsync(CleanId, now, ct));
        });
    }

    [Fact]
    public async Task ASkippedDatabase_ComesBackWithItsReason_NeverScanned_NeverNotYetScanned_AndNeverClean()
    {
        var now = DateTime.UtcNow;
        var config = now.AddHours(-2);
        var scanAt = now.AddHours(-1);
        await WithStoreAsync(async (c, ct) =>
        {
            foreach (var name in new[] { "Sales", "Fresh", "Mirror", "Snap", "Locked", "Old", "Both" })
                await ConfigRow(c, ct, name, "ONLINE", config);

            /* Sales is scanned and clean. Mirror, Snap and Locked were skipped on purpose (the newest skip row wins). Old's skip row is
               older than the window, so it is just waiting. Both was scanned in the window and later skipped: the scan stands. Fresh has nothing. */
            await Marker(c, ct, DataId, DataServer, "Sales", scanAt);
            await Skip(c, ct, "Mirror", IdentityCapacityCollector.SkipNoAccess, now.AddHours(-9));
            await Skip(c, ct, "Mirror", IdentityCapacityCollector.SkipSecondary, now.AddHours(-3));
            await Skip(c, ct, "Snap", IdentityCapacityCollector.SkipSnapshot, now.AddHours(-3));
            await Skip(c, ct, "Locked", IdentityCapacityCollector.SkipNoAccess, now.AddHours(-3));
            await Skip(c, ct, "Old", IdentityCapacityCollector.SkipSnapshot, now.AddDays(-20));
            await Marker(c, ct, DataId, DataServer, "Both", now.AddHours(-30));
            await Column(c, ct, "Both", "Orders", "int", 10, "2040000000", "1", "1", 95.0, now.AddHours(-30));
            await Skip(c, ct, "Both", IdentityCapacityCollector.SkipSecondary, now.AddHours(-3));
        }, async (postgres, ct) =>
        {
            var read = await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.All, now.AddHours(-168), now, 30, cancellationToken: ct);

            /* A skip row is not a scan marker: it never makes a database scanned. */
            Assert.Equal(new[] { "Both", "Sales" }, read.Databases.Select(d => d.DatabaseName).ToArray());
            Assert.Equal(new[] { "Fresh", "Old" }, read.Unscanned.Select(d => d.DatabaseName).ToArray());
            Assert.Equal(
                new[] { "Locked:no_access", "Mirror:secondary", "Snap:snapshot" },
                read.Skipped.Select(d => d.DatabaseName + ":" + d.Reason).ToArray());
            Assert.Equal("not scanned: readable secondary", read.Skipped.Single(d => d.DatabaseName == "Mirror").Text);

            var root = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, null, 200, null, ct));
            Assert.False(root.TryGetProperty("status", out _), "skipped databases are not an empty (clean) answer");
            var summary = root.GetProperty("summary");
            Assert.Equal(2, summary.GetProperty("databases_scanned").GetInt32());
            Assert.Equal(2, summary.GetProperty("databases_not_yet_scanned").GetInt32());
            Assert.Equal(3, summary.GetProperty("databases_skipped").GetInt32());
            var databases = root.GetProperty("databases").EnumerateArray().ToDictionary(d => d.GetProperty("database").GetString()!);
            Assert.False(databases["Locked"].GetProperty("scanned").GetBoolean());
            Assert.Equal("no_access", databases["Locked"].GetProperty("skip_reason").GetString());
            Assert.Contains("Amazon RDS", databases["Locked"].GetProperty("scan_note").GetString());
            Assert.Equal(JsonValueKind.Null, databases["Fresh"].GetProperty("skip_reason").ValueKind);
            Assert.Equal(JsonValueKind.Null, databases["Sales"].GetProperty("skip_reason").ValueKind);

            /* Only skipped databases in the filter: still not clean. */
            var onlySkipped = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, "Snap", 200, null, ct));
            Assert.Equal("unavailable", onlySkipped.GetProperty("status").GetString());
            Assert.Contains("Snap - not scanned: database snapshot", onlySkipped.GetProperty("message").GetString());

            /* The fleet chip keeps the newest SCAN: Both's later skip row must not become "the newest marker" and hide its 95 percent column. */
            var card = await DarlingFleetReader.ReadIdentityCapacityAsync(postgres, now, ct);
            Assert.Equal(1, card[DataId].ColumnsAtBar);
            Assert.Equal(IdentityCapacityMath.BandCritical, card[DataId].WorstBand);
        });
    }

    /// <summary>
    /// #8818: the band is the worse of the percent grade and the days-left grade on every reader. A column 67 percent used with 17 days left is
    /// warning on days, one 47 percent used with under 7 days left is critical on days, one 75 percent used going nowhere is warning on percent, and
    /// a column below 70 percent with one sample stays ok. The tool, the fleet card and the Viewer card agree, and the cards name the column that
    /// bands the server, not the fullest.
    /// </summary>
    [Fact]
    public async Task TheBand_GradesDaysLeftBesidePercent_OnTheTool_TheFleetCard_AndTheViewerCard()
    {
        var now = DateTime.UtcNow;
        var oldAt = now.AddDays(-3);
        var newAt = now.AddHours(-1);
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Sales", oldAt);
            await Marker(c, ct, DataId, DataServer, "Sales", newAt);
            /* 67.2 percent, 120 million in about 2.96 days: about 17 days left. */
            await Column(c, ct, "Sales", "Racing", "int", 10, "1323000000", "1", "1", 61.6, oldAt);
            await Column(c, ct, "Sales", "Racing", "int", 10, "1443000000", "1", "1", 67.2, newAt);
            /* 46.6 percent, 600 million in about 2.96 days: about 5.6 days left. */
            await Column(c, ct, "Sales", "Burning", "int", 10, "400000000", "1", "1", 18.6, oldAt);
            await Column(c, ct, "Sales", "Burning", "int", 10, "1000000000", "1", "1", 46.6, newAt);
            /* 75 percent, 3,000 in 3 days: warning on percent. */
            await Column(c, ct, "Sales", "Steady", "int", 10, "1610000000", "1", "1", 75.0, oldAt);
            await Column(c, ct, "Sales", "Steady", "int", 10, "1610003000", "1", "1", 75.0, newAt);
            /* 69 percent with one sample: no rate, so the percent grades it alone. */
            await Column(c, ct, "Sales", "NoRate", "int", 10, "1480000000", "1", "1", 68.9, newAt);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, null, 200, null, ct));
            var columns = root.GetProperty("columns").EnumerateArray().ToDictionary(x => x.GetProperty("table").GetString()!);
            Assert.Equal("warning", columns["Racing"].GetProperty("band").GetString());
            Assert.Equal("days", columns["Racing"].GetProperty("band_reason").GetString());
            Assert.Equal("critical", columns["Burning"].GetProperty("band").GetString());
            Assert.Equal("days", columns["Burning"].GetProperty("band_reason").GetString());
            Assert.Equal("warning", columns["Steady"].GetProperty("band").GetString());
            Assert.Equal("percent", columns["Steady"].GetProperty("band_reason").GetString());
            Assert.Equal("ok", columns["NoRate"].GetProperty("band").GetString());
            Assert.Equal(JsonValueKind.Null, columns["NoRate"].GetProperty("band_reason").ValueKind);
            var summary = root.GetProperty("summary");
            Assert.Equal(1, summary.GetProperty("critical").GetInt32());
            Assert.Equal(2, summary.GetProperty("warning").GetInt32());
            /* The fullest column (Steady) is only warning: the summary's worst band is the worst of all of them. */
            Assert.Equal("critical", summary.GetProperty("worst_band").GetString());

            var card = await DarlingFleetReader.ReadIdentityCapacityAsync(postgres, now, ct);
            var fleet = Assert.Single(card).Value;
            Assert.Equal("critical", fleet.WorstBand);
            Assert.Equal(3, fleet.ColumnsAtBar);
            Assert.Equal(1, fleet.CriticalColumns);
            Assert.Equal("Burning", fleet.WorstTable?.Split('.').Last());
            Assert.Equal("days", fleet.WorstBandReason);
            Assert.InRange(fleet.WorstDaysToExhaustion!.Value, 5, 7);
            /* By hand: 600,000,000 values in 71 hours is 202,816,901.4 a day, and 1,147,483,647 left at that rate is 5.658 days. The card and the tool read the same oldest sample. */
            Assert.Equal(5.7, fleet.WorstDaysToExhaustion!.Value);
            Assert.Equal(5.7, columns["Burning"].GetProperty("days_to_exhaustion").GetDouble());
            Assert.Equal(202816901.4, columns["Burning"].GetProperty("rate_per_day").GetDouble());
            Assert.Equal(17.4, columns["Racing"].GetProperty("days_to_exhaustion").GetDouble());

            await using var viewer = new PerformanceMonitor.Darling.Viewer.ViewerDataService(_storeConnectionString);
            var viewerCard = await viewer.GetIdentityCapacityCardAsync(DataId, now, ct);
            Assert.Equal("critical", viewerCard!.WorstBand);
            Assert.Equal(3, viewerCard.ColumnsAtBar);
            Assert.Equal("Burning", viewerCard.Worst!.TableName);
            Assert.Equal("days", viewerCard.Worst.BandReason);
        });
    }

    [Fact]
    public async Task ACriticalColumnWithValuesLeft_IsNearItAndNotAtItsLimit_OnTheFleetCardAndTheViewerCard()
    {
        var now = DateTime.UtcNow;
        var newAt = now.AddHours(-1);
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Sales", newAt);
            /* 92.8 percent used with 153,994,682 values left: in the critical band, and an insert still works. */
            await Column(c, ct, "Sales", "Orders", "int", 10, "1993488965", "1", "1", 92.8, newAt);
        }, async (postgres, ct) =>
        {
            var fleet = Assert.Single(await DarlingFleetReader.ReadIdentityCapacityAsync(postgres, now, ct)).Value;
            Assert.Equal(1, fleet.CriticalColumns);
            Assert.Equal(0, fleet.ExhaustedColumns);
            Assert.Equal("153994682", fleet.WorstValuesRemaining);
            Assert.Equal("Identity capacity critical (1 column near its limit)", ServerHealthClassifier.IdentityCapacityReason(fleet.ColumnsAtBar, fleet.CriticalColumns, fleet.ExhaustedColumns));

            await using var viewer = new PerformanceMonitor.Darling.Viewer.ViewerDataService(_storeConnectionString);
            var viewerCard = await viewer.GetIdentityCapacityCardAsync(DataId, now, ct);
            Assert.Equal(0, viewerCard!.ExhaustedColumns);
            Assert.Equal(fleet.ExhaustedColumns, viewerCard.ExhaustedColumns);
        });
    }

    [Fact]
    public async Task AFullColumnBesideACriticalOneWithValuesLeft_IsCountedAtItsLimit_OnTheFleetCardAndTheViewerCard()
    {
        var now = DateTime.UtcNow;
        var newAt = now.AddHours(-1);
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Sales", newAt);
            /* No value left: the next insert fails. */
            await Column(c, ct, "Sales", "Full", "int", 10, "2147483647", "1", "1", 100.0, newAt);
            await Column(c, ct, "Sales", "Orders", "int", 10, "1993488965", "1", "1", 92.8, newAt);
            await Column(c, ct, "Sales", "Warm", "int", 10, "1600000000", "1", "1", 74.5, newAt);
        }, async (postgres, ct) =>
        {
            var fleet = Assert.Single(await DarlingFleetReader.ReadIdentityCapacityAsync(postgres, now, ct)).Value;
            Assert.Equal(3, fleet.ColumnsAtBar);
            Assert.Equal(2, fleet.CriticalColumns);
            Assert.Equal(1, fleet.ExhaustedColumns);
            Assert.Equal("Identity capacity critical (1 column at its limit, 2 near it)", ServerHealthClassifier.IdentityCapacityReason(fleet.ColumnsAtBar, fleet.CriticalColumns, fleet.ExhaustedColumns));

            await using var viewer = new PerformanceMonitor.Darling.Viewer.ViewerDataService(_storeConnectionString);
            var viewerCard = await viewer.GetIdentityCapacityCardAsync(DataId, now, ct);
            Assert.Equal(3, viewerCard!.ColumnsAtBar);
            Assert.Equal(2, viewerCard.CriticalColumns);
            Assert.Equal(1, viewerCard.ExhaustedColumns);
        });
    }

    private static Task ConfigRow(NpgsqlConnection c, CancellationToken ct, string database, string state, DateTime at) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_config (config_id, capture_time, server_id, server_name, database_name, state_desc) VALUES ($1,$2,$3,$4,$5,$6)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), DataId, DataServer, database, state);

    [Fact]
    public async Task ADatabaseWithNoScanInTheWindow_IsListedAsNotYetScanned_WithItsLastScanWhenOneExists_NeverLeftOutOrClean()
    {
        var now = DateTime.UtcNow;
        var oldConfig = now.AddDays(-3);
        var newConfig = now.AddHours(-2);
        var scanAt = now.AddHours(-1);
        var earlierScan = now.AddDays(-20);
        await WithStoreAsync(async (c, ct) =>
        {
            /* An older config capture still lists a database that was dropped since: only the newest capture counts. */
            await ConfigRow(c, ct, "Dropped", "ONLINE", oldConfig);
            foreach (var (name, state) in new[]
            {
                ("Sales", "ONLINE"), ("Fresh", "ONLINE"), ("Behind", "ONLINE"), ("Offline", "OFFLINE"),
                ("ReportServer", "ONLINE"), ("master", "ONLINE"), ("PerformanceMonitor", "ONLINE"),
            })
                await ConfigRow(c, ct, name, state, newConfig);

            /* Sales was scanned in the window (and is clean). Behind was scanned 20 days ago, outside the 7-day window. Fresh never was. */
            await Marker(c, ct, DataId, DataServer, "Sales", scanAt);
            await Marker(c, ct, DataId, DataServer, "Behind", earlierScan);
            await Marker(c, ct, DataId, DataServer, "Behind", earlierScan.AddDays(-1));
        }, async (postgres, ct) =>
        {
            var read = await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.All, now.AddHours(-168), now, 30, cancellationToken: ct);

            Assert.Equal(new[] { "Sales" }, read.Databases.Select(d => d.DatabaseName).ToArray());
            Assert.Equal(new[] { "Behind", "Fresh" }, read.Unscanned.Select(d => d.DatabaseName).ToArray());
            Assert.Equal(DarlingMcpTestData.Naive(earlierScan), read.Unscanned.Single(d => d.DatabaseName == "Behind").LastScannedAt!.Value, TimeSpan.FromMilliseconds(5));
            Assert.Null(read.Unscanned.Single(d => d.DatabaseName == "Fresh").LastScannedAt);

            /* The database filter narrows the list the same way it narrows the scans. */
            var one = await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.One("Fresh"), now.AddHours(-168), now, 30, cancellationToken: ct);
            Assert.Equal(new[] { "Fresh" }, one.Unscanned.Select(d => d.DatabaseName).ToArray());
            Assert.Empty(one.Databases);

            var root = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, null, 200, null, ct));
            Assert.False(root.TryGetProperty("status", out _), "a server with a database not yet scanned is not an empty (clean) answer");
            Assert.Equal(1, root.GetProperty("summary").GetProperty("databases_scanned").GetInt32());
            Assert.Equal(2, root.GetProperty("summary").GetProperty("databases_not_yet_scanned").GetInt32());
            var databases = root.GetProperty("databases").EnumerateArray().ToDictionary(d => d.GetProperty("database").GetString()!);
            Assert.True(databases["Sales"].GetProperty("scanned").GetBoolean());
            Assert.False(databases["Fresh"].GetProperty("scanned").GetBoolean());
            Assert.Equal(JsonValueKind.Null, databases["Fresh"].GetProperty("last_scanned_at").ValueKind);
            Assert.Equal(JsonValueKind.String, databases["Behind"].GetProperty("last_scanned_at").ValueKind);
            Assert.False(databases.ContainsKey("Dropped") || databases.ContainsKey("Offline") || databases.ContainsKey("ReportServer")
                || databases.ContainsKey("master") || databases.ContainsKey("PerformanceMonitor"));

            /* No scan in the window at all, but databases waiting: unavailable, naming them. */
            var none = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, "Fresh", 200, null, ct));
            Assert.Equal("unavailable", none.GetProperty("status").GetString());
            Assert.Contains("1 database not yet scanned (Fresh)", none.GetProperty("message").GetString());
        });
    }

    private static async Task SetScopeAsync(NpgsqlDataSource postgres, int? serverId, string[]? databases, CancellationToken ct)
    {
        await using (var delete = postgres.CreateCommand("DELETE FROM config.config_collector_schedules WHERE collector_name = 'identity_capacity' AND server_id IS NOT DISTINCT FROM $1"))
        {
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)serverId ?? DBNull.Value });
            await delete.ExecuteNonQueryAsync(ct);
        }

        await using var insert = postgres.CreateCommand("INSERT INTO config.config_collector_schedules (server_id, collector_name, databases) VALUES ($1, 'identity_capacity', $2)");
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)serverId ?? DBNull.Value });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)databases ?? DBNull.Value });
        await insert.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task ADatabaseTheCollectorsOwnScopeLeavesOut_IsNeverListedAsNotYetScanned_ServerRowFirst_ThenTheFleetRow_AnEmptyListMeansNoScope()
    {
        var now = DateTime.UtcNow;
        await WithStoreAsync(async (c, ct) =>
        {
            foreach (var name in new[] { "Alpha", "Beta", "Gamma" })
                await ConfigRow(c, ct, name, "ONLINE", now.AddHours(-2));
        }, async (postgres, ct) =>
        {
            async Task<string[]> Waiting() =>
                (await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.All, now.AddHours(-168), now, 30, cancellationToken: ct))
                    .Unscanned.Select(d => d.DatabaseName).ToArray();

            /* No scope row: every online database is waiting. */
            Assert.Equal(new[] { "Alpha", "Beta", "Gamma" }, await Waiting());

            /* The server's own row scopes the collector to two databases (hand-edited case and spaces): the third is not waiting, the collector never goes there. */
            await SetScopeAsync(postgres, DataId, new[] { " alpha ", "BETA", "  " }, ct);
            Assert.Equal(new[] { "Alpha", "Beta" }, await Waiting());

            /* The tool agrees: Gamma is in neither list. */
            var root = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, null, 200, null, ct));
            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            Assert.Contains("2 databases not yet scanned (Alpha, Beta)", root.GetProperty("message").GetString());
            Assert.DoesNotContain("Gamma", root.GetProperty("message").GetString());

            /* An empty list on the server's row is "no scope at this level" and stops the fall-through to a fleet scope. */
            await SetScopeAsync(postgres, null, new[] { "Gamma" }, ct);
            await SetScopeAsync(postgres, DataId, Array.Empty<string>(), ct);
            Assert.Equal(new[] { "Alpha", "Beta", "Gamma" }, await Waiting());

            /* A NULL list on the server's row falls through to the fleet row. */
            await SetScopeAsync(postgres, DataId, null, ct);
            Assert.Equal(new[] { "Gamma" }, await Waiting());
        });
    }

    [Fact]
    public async Task TheNarrowRead_GivesTheSameColumnsAndScannedDatabasesAsTheFullRead_AndNoListingOfDatabasesWaiting()
    {
        var now = DateTime.UtcNow;
        var oldAt = now.AddDays(-4);
        var newAt = now.AddHours(-3);
        await WithStoreAsync(async (c, ct) =>
        {
            await ConfigRow(c, ct, "Sales", "ONLINE", now.AddHours(-2));
            await ConfigRow(c, ct, "Waiting", "ONLINE", now.AddHours(-2));
            await Marker(c, ct, DataId, DataServer, "Sales", oldAt);
            await Column(c, ct, "Sales", "Orders", "int", 10, "1500000000", "1", "1", 69.8, oldAt);
            await Marker(c, ct, DataId, DataServer, "Sales", newAt);
            await Column(c, ct, "Sales", "Orders", "int", 10, "1800000000", "1", "1", 83.8, newAt);
            await Column(c, ct, "Sales", "Lines", "int", 10, "300000000", "1", "1", 14.0, newAt);
        }, async (postgres, ct) =>
        {
            var start = now.AddHours(-168);
            var full = await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.All, start, now, 30, cancellationToken: ct);
            var narrow = await DarlingIdentityCapacityReader.ReadNewestScansAsync(postgres, DataId, DatabaseFilter.All, start, now, 30, cancellationToken: ct);

            Assert.Equal(2, narrow.Columns.Count);
            Assert.Equal(full.Columns.Select(x => (x.TableName, x.PercentUsed, x.CapturedAt, x.FirstValue, x.FirstAt)), narrow.Columns.Select(x => (x.TableName, x.PercentUsed, x.CapturedAt, x.FirstValue, x.FirstAt)));
            Assert.Equal(new BigInteger(1500000000), narrow.Columns.Single(x => x.TableName == "Orders").FirstValue);
            Assert.Equal(full.Databases.Select(x => (x.DatabaseName, x.ScannedAt)), narrow.Databases.Select(x => (x.DatabaseName, x.ScannedAt)));
            Assert.True(narrow.HasScan);
            Assert.Equal(new[] { "Waiting" }, full.Unscanned.Select(x => x.DatabaseName).ToArray());
            Assert.Empty(narrow.Unscanned);
        });
    }

    private static Task State(NpgsqlConnection c, CancellationToken ct, string database, string state, DateTime at) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) VALUES ($1,$2,$3,$4,$5,5,$6,FALSE)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), DataId, DataServer, database, state);

    /// <summary>#7547: a dropped database keeps its last marker and a full column for the 7-day window. Every surface (the tool and the web panel behind it,
    /// the Viewer card, the alert's narrow read and the fleet tile) must stop counting it once the server's newest database snapshot no longer names it.</summary>
    [Fact]
    public async Task ADroppedDatabase_StopsCountingAndListing_ButANewOneStays_AndANamedDatabaseIsAnswered()
    {
        var now = DateTime.UtcNow;
        var scanAt = now.AddDays(-2);
        var snapshotAt = now.AddMinutes(-10);
        await WithStoreAsync(async (c, ct) =>
        {
            /* Gone: scanned two days ago with a column at 100 percent, in no database_states snapshot since. */
            await Marker(c, ct, DataId, DataServer, "Gone", scanAt);
            await Column(c, ct, "Gone", "Full", "int", 10, "2147483647", "1", "1", 100.0, scanAt);
            await Marker(c, ct, DataId, DataServer, "Sales", scanAt);
            await Column(c, ct, "Sales", "Orders", "int", 10, "1600000000", "1", "1", 74.5, scanAt);
            /* Created after the snapshot was taken, then scanned: not in the snapshot yet, but its marker is newer than it. */
            await Marker(c, ct, DataId, DataServer, "Fresh", now.AddMinutes(-5));
            await Column(c, ct, "Fresh", "Id", "int", 10, "1600000000", "1", "1", 74.5, now.AddMinutes(-5));
            await State(c, ct, "Gone", "ONLINE", now.AddDays(-3));
            await State(c, ct, "Sales", "ONLINE", snapshotAt);
        }, async (postgres, ct) =>
        {
            var start = now.AddHours(-168);
            var full = await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.All, start, now, 30, cancellationToken: ct);
            var narrow = await DarlingIdentityCapacityReader.ReadNewestScansAsync(postgres, DataId, DatabaseFilter.All, start, now, 30, cancellationToken: ct);
            foreach (var read in new[] { full, narrow })
            {
                Assert.Equal(new[] { "Fresh", "Sales" }, read.Databases.Select(d => d.DatabaseName).ToArray());
                Assert.DoesNotContain(read.Columns, x => x.DatabaseName == "Gone");
                Assert.Equal(2, read.Columns.Count);
            }

            /* The Viewer card and the fleet tile count Sales and Fresh, not Gone's 100 percent column too. */
            await using var viewer = new PerformanceMonitor.Darling.Viewer.ViewerDataService(_storeConnectionString);
            var viewerCard = await viewer.GetIdentityCapacityCardAsync(DataId, now, ct);
            Assert.Equal(2, viewerCard!.ColumnsAtBar);
            var fleet = await DarlingFleetReader.ReadIdentityCapacityAsync(postgres, now, ct);
            Assert.Equal(2, fleet[DataId].ColumnsAtBar);

            /* The tool's databases_scanned. */
            var tool = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, DatabaseFilter.All, 200, null, ct));
            Assert.Equal(2,tool.GetProperty("summary").GetProperty("databases_scanned").GetInt32());

            /* A caller that names the database asks about its history and gets it. */
            var named = await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.One("Gone"), start, now, 30, cancellationToken: ct);
            Assert.Equal(new[] { "Gone" }, named.Databases.Select(d => d.DatabaseName).ToArray());
            Assert.Single(named.Columns);
        });
    }

    /// <summary>
    /// #10247: a database set OFFLINE after its last scan keeps that scan as its newest for the whole window (the collector scans only ONLINE
    /// databases), so its full column kept warning. Every surface leaves it out once the newest state snapshot records it as not ONLINE: the tool and
    /// the web panel behind it, the Viewer card, the alert's narrow read and the fleet tile. A scan stamped after the snapshot stays (the database may be
    /// back), a database the newest run could not scan for another reason (a skip row) keeps its last answer, and a database that is ONLINE again stays.
    /// </summary>
    [Fact]
    public async Task AnOfflineDatabase_StopsCountingAndListing_OnEverySurface_ButANewerScan_ASkippedOne_AndOneBackOnlineStay()
    {
        var now = DateTime.UtcNow;
        var scanAt = now.AddDays(-2);
        var snapshotAt = now.AddMinutes(-10);
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Parked", scanAt);
            await Column(c, ct, "Parked", "Audit", "int", 10, "2147483647", "1", "1", 100.0, scanAt);
            await Marker(c, ct, DataId, DataServer, "Sales", scanAt);
            await Column(c, ct, "Sales", "Orders", "int", 10, "1600000000", "1", "1", 74.5, scanAt);
            /* Scanned (so ONLINE) after the snapshot that says OFFLINE: the database may be back. */
            await Marker(c, ct, DataId, DataServer, "Back", now.AddMinutes(-5));
            await Column(c, ct, "Back", "Id", "int", 10, "1600000000", "1", "1", 74.5, now.AddMinutes(-5));
            /* The newest run could not enter it: a skip row is not a scan, so its last scan is still its answer. */
            await Marker(c, ct, DataId, DataServer, "Denied", scanAt);
            await Column(c, ct, "Denied", "Log", "int", 10, "1700000000", "1", "1", 79.2, scanAt);
            await Skip(c, ct, "Denied", IdentityCapacityCollector.SkipNoAccess, now.AddHours(-1));
            /* OFFLINE earlier, ONLINE again in the newest snapshot. */
            await Marker(c, ct, DataId, DataServer, "Returned", scanAt);
            await Column(c, ct, "Returned", "Id", "int", 10, "1800000000", "1", "1", 83.8, scanAt);
            await State(c, ct, "Returned", "OFFLINE", now.AddDays(-1));
            await State(c, ct, "Returned", "ONLINE", snapshotAt);
            await State(c, ct, "Parked", "ONLINE", now.AddDays(-3));
            await State(c, ct, "Parked", "OFFLINE", snapshotAt);
            await State(c, ct, "Sales", "ONLINE", snapshotAt);
            await State(c, ct, "Back", "OFFLINE", snapshotAt);
            await State(c, ct, "Denied", "ONLINE", snapshotAt);
        }, async (postgres, ct) =>
        {
            var start = now.AddHours(-168);
            var full = await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.All, start, now, 30, cancellationToken: ct);
            var narrow = await DarlingIdentityCapacityReader.ReadNewestScansAsync(postgres, DataId, DatabaseFilter.All, start, now, 30, cancellationToken: ct);
            foreach (var read in new[] { full, narrow })
            {
                Assert.Equal(new[] { "Back", "Denied", "Returned", "Sales" }, read.Databases.Select(d => d.DatabaseName).ToArray());
                Assert.DoesNotContain(read.Columns, x => x.DatabaseName == "Parked");
                Assert.Equal(4, read.Columns.Count);
                Assert.Equal(new[] { "Parked" }, read.Omitted.ToArray());
            }

            await using var viewer = new PerformanceMonitor.Darling.Viewer.ViewerDataService(_storeConnectionString);
            var viewerCard = await viewer.GetIdentityCapacityCardAsync(DataId, now, ct);
            Assert.Equal(4, viewerCard!.ColumnsAtBar);
            var fleet = await DarlingFleetReader.ReadIdentityCapacityAsync(postgres, now, ct);
            Assert.Equal(4, fleet[DataId].ColumnsAtBar);
            Assert.NotEqual("Parked", fleet[DataId].WorstDatabase);

            var tool = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, DatabaseFilter.All, 200, null, ct));
            Assert.Equal(4, tool.GetProperty("summary").GetProperty("databases_scanned").GetInt32());

            /* A caller that names the database asks about its history and gets it. */
            var named = await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.One("Parked"), start, now, 30, cancellationToken: ct);
            Assert.Equal(new[] { "Parked" }, named.Databases.Select(d => d.DatabaseName).ToArray());
            Assert.Single(named.Columns);
        });
    }

    /// <summary>#10247: a database that is not ONLINE and has no scan in the window is not listed as "not yet scanned" because an older config capture
    /// still calls it ONLINE: the collector never scans it, so it would wait forever.</summary>
    [Fact]
    public async Task AnOfflineDatabaseWithNoScan_IsNeverListedAsNotYetScanned()
    {
        var now = DateTime.UtcNow;
        await WithStoreAsync(async (c, ct) =>
        {
            await ConfigRow(c, ct, "Parked", "ONLINE", now.AddDays(-20));
            await ConfigRow(c, ct, "Sales", "ONLINE", now.AddDays(-20));
            await State(c, ct, "Parked", "OFFLINE", now.AddMinutes(-10));
            await State(c, ct, "Sales", "ONLINE", now.AddMinutes(-10));
        }, async (postgres, ct) =>
        {
            var read = await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.All, now.AddHours(-168), now, 30, cancellationToken: ct);
            Assert.Equal(new[] { "Sales" }, read.Unscanned.Select(d => d.DatabaseName).ToArray());
        });
    }

    /// <summary>#10247: with no usable state snapshot (older than its horizon) nothing is left out: missing data never clears a warning.</summary>
    [Fact]
    public async Task AStateSnapshotOlderThanItsHorizon_LeavesTheOfflineDatabasesLastScanAlone()
    {
        var now = DateTime.UtcNow;
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Parked", now.AddDays(-2));
            await Column(c, ct, "Parked", "Audit", "int", 10, "2147483647", "1", "1", 100.0, now.AddDays(-2));
            await State(c, ct, "Parked", "OFFLINE", now.AddHours(-10));
        }, async (postgres, ct) =>
        {
            var read = await DarlingIdentityCapacityReader.ReadNewestScansAsync(postgres, DataId, DatabaseFilter.All, now.AddHours(-168), now, 30, cancellationToken: ct);
            Assert.Equal(new[] { "Parked" }, read.Databases.Select(d => d.DatabaseName).ToArray());
            Assert.Single(read.Columns);
            Assert.Empty(read.Omitted);
        });
    }

    /// <summary>#10247: the alert. A database at its bar raises "Identity Capacity", the database is set OFFLINE, and the next pass clears the alert through
    /// the normal path even when that database was the only one scanned (the read is then empty of scans, but it judged the database).</summary>
    [Fact]
    public async Task TheAlert_ForAColumnOnADatabaseSetOffline_ClearsThroughTheNormalPath_EvenWhenItWasTheOnlyScannedDatabase()
    {
        var now = DateTime.UtcNow;
        var h = new DarlingSelfAlertTests.Harness { IdentityCapacityEnabled = true, Now = now };
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Parked", now.AddDays(-2));
            await Column(c, ct, "Parked", "Audit", "int", 10, "2147483647", "1", "1", 100.0, now.AddDays(-2));
            await State(c, ct, "Parked", "ONLINE", now.AddMinutes(-40));
        }, async (postgres, ct) =>
        {
            var e = h.Build();
            await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);
            Assert.Single(h.Deliverer.Outcomes);
            Assert.Empty(h.History.Records);

            await using (var connection = new NpgsqlConnection(_storeConnectionString))
            {
                await connection.OpenAsync(ct);
                await State(connection, ct, "Parked", "OFFLINE", now.AddMinutes(-10));
            }

            await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);
            var cleared = Assert.Single(h.History.Records);
            Assert.Equal("Identity Capacity Cleared", cleared.MetricName);

            /* The tool answers the same empty state with the same status word, keeps its general message, and adds that the scanned database is OFFLINE. */
            var tool = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, DatabaseFilter.All, 200, null, ct));
            Assert.Equal("unavailable", tool.GetProperty("status").GetString());
            var message = tool.GetProperty("message").GetString()!;
            Assert.StartsWith("No identity capacity scan in the 168-hour window ending ", message, StringComparison.Ordinal);
            Assert.Contains("Parked", message, StringComparison.Ordinal);
            Assert.Contains("OFFLINE as of", message, StringComparison.Ordinal);
        });
    }

    /// <summary>#14256: the alerted database's last scan leaves the window while another database is still scanned. The alert stays open while the server
    /// still has the database, and clears once the newest snapshot no longer lists it.</summary>
    [Fact]
    public async Task TheAlert_ForADatabaseWhoseLastScanLeftTheWindow_StaysOpen_UntilTheDatabaseIsDropped()
    {
        var now = DateTime.UtcNow;
        var h = new DarlingSelfAlertTests.Harness { IdentityCapacityEnabled = true, Now = now.AddDays(-8) };
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Sales", now.AddDays(-8).AddHours(-1));
            await Column(c, ct, "Sales", "Orders", "int", 10, "2147483647", "1", "1", 100.0, now.AddDays(-8).AddHours(-1));
            await Marker(c, ct, DataId, DataServer, "Audit", now.AddHours(-1));
            await State(c, ct, "Sales", "ONLINE", now.AddMinutes(-40));
            await State(c, ct, "Audit", "ONLINE", now.AddMinutes(-40));
        }, async (postgres, ct) =>
        {
            var e = h.Build();
            await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);
            Assert.Single(h.Deliverer.Outcomes);

            h.Now = now;
            await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);
            Assert.Empty(h.History.Records);

            await using (var connection = new NpgsqlConnection(_storeConnectionString))
            {
                await connection.OpenAsync(ct);
                await State(connection, ct, "Audit", "ONLINE", now.AddMinutes(-10));
            }

            await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);
            Assert.Single(h.History.Records);
        });
    }

    /// <summary>#14256: a database the collector leaves out on purpose is never scanned again, so its alert clears. One the login cannot open still has
    /// its full column, so that alert stays, and so does one whose skip row is older than the collector's newest run.</summary>
    [Theory]
    [InlineData(null, "audit", 1, true)]
    [InlineData(null, "SALES", 1, false)]
    [InlineData(IdentityCapacityCollector.SkipSecondary, null, 1, true)]
    [InlineData(IdentityCapacityCollector.SkipSnapshot, null, 1, true)]
    [InlineData(IdentityCapacityCollector.SkipNoAccess, null, 1, false)]
    [InlineData(IdentityCapacityCollector.SkipSecondary, null, 49, false)]
    [InlineData(IdentityCapacityCollector.SkipSnapshot, null, 49, false)]
    public async Task TheAlert_ForADatabaseTheCollectorNoLongerScans_ClearsOnlyWhenItIsLeftOutOnPurpose(string? skipReason, string? scope, int skipHoursAgo, bool clears)
    {
        var now = DateTime.UtcNow;
        var h = new DarlingSelfAlertTests.Harness { IdentityCapacityEnabled = true, Now = now.AddDays(-8) };
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Sales", now.AddDays(-8).AddHours(-1));
            await Column(c, ct, "Sales", "Orders", "int", 10, "2147483647", "1", "1", 100.0, now.AddDays(-8).AddHours(-1));
            await Marker(c, ct, DataId, DataServer, "Audit", now.AddHours(-1));
            await State(c, ct, "Sales", "ONLINE", now.AddMinutes(-40));
            await State(c, ct, "Audit", "ONLINE", now.AddMinutes(-40));
            if (skipReason is not null)
            {
                await Skip(c, ct, "Sales", IdentityCapacityCollector.SkipNoAccess, now.AddHours(-skipHoursAgo - 2));
                await Skip(c, ct, "Sales", skipReason, now.AddHours(-skipHoursAgo));
            }

            /* The newest run, logged a few minutes after the rows it wrote. */
            await RunLogged(c, ct, now.AddMinutes(-56), null);
        }, async (postgres, ct) =>
        {
            var e = h.Build();
            await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);
            Assert.Single(h.Deliverer.Outcomes);

            if (scope is not null)
            {
                await SetScopeAsync(postgres, DataId, [scope], ct);
            }

            h.Now = now;
            await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);
            Assert.Equal(clears ? 1 : 0, h.History.Records.Count);
            Assert.Single(h.Deliverer.Outcomes);
        });
    }

    /// <summary>#14256: a database on the Excluded Databases list, or one an Azure SQL Database server's complete run no longer lists, is never scanned
    /// again, so its alert clears and another database can alert. A partial run, a server that is not Azure, and a run that listed it before the window keep it.</summary>
    [Theory]
    [InlineData("sales", 3, true, null, true, false)]
    [InlineData("Sal*", 3, true, null, true, false)]
    [InlineData("Audit", 3, true, null, false, false)]
    [InlineData(null, 3, true, null, false, false)]
    [InlineData(null, 5, true, null, true, false)]
    [InlineData(null, 5, true, null, true, true)]
    [InlineData(null, 5, true, "1 of 2 databases failed", false, false)]
    [InlineData(null, 5, false, null, false, false)]
    public async Task TheAlert_ForAnExcludedOrDroppedDatabase_ClearsAndLetsAnotherDatabaseAlert(string? excluded, int edition, bool laterRun, string? note, bool clears, bool restart)
    {
        var now = DateTime.UtcNow;
        var h = new DarlingSelfAlertTests.Harness { IdentityCapacityEnabled = true, Now = now.AddDays(-7) };
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE collect.servers SET sql_engine_edition = $2 WHERE server_id = $1", DataId, edition);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host, excluded_databases) VALUES ($1, $2, 'h1', $3)",
                DataId, DataServer, excluded is null ? Array.Empty<string>() : new[] { excluded });

            /* The run that listed Sales started just before the later window and was logged just inside it. */
            await Marker(c, ct, DataId, DataServer, "Sales", now.AddDays(-7).AddMinutes(-1));
            await Column(c, ct, "Sales", "Orders", "int", 10, "2147483647", "1", "1", 100.0, now.AddDays(-7).AddMinutes(-1));
            await RunLogged(c, ct, now.AddDays(-7).AddMinutes(1), null);
            if (laterRun)
            {
                await Marker(c, ct, DataId, DataServer, "Audit", now.AddHours(-1));
                await RunLogged(c, ct, now.AddMinutes(-56), note);
            }
        }, async (postgres, ct) =>
        {
            var e = h.Build();
            await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);
            Assert.Single(h.Deliverer.Outcomes);

            h.Now = now;
            if (restart)
            {
                /* The first look after a restart learns the names from the sent row, and the next one asks the store about them. */
                var row = new AlertHistoryFire(now.AddDays(-7), 1, AlertContextSerializer.Serialize(h.Deliverer.Outcomes[0].Context ?? new AlertContext()));
                h.History.StandingFor = (_, _) => new AlertHistoryStanding(new[] { row }, Array.Empty<AlertHistoryClear>());
                e = h.Build();
                await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);
                Assert.Empty(h.History.Records);
            }

            await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);
            Assert.Equal(clears ? 1 : 0, h.History.Records.Count);
            Assert.Single(h.Deliverer.Outcomes);
            if (!clears)
            {
                return;
            }

            await using var connection = new NpgsqlConnection(_storeConnectionString);
            await connection.OpenAsync(ct);
            await Marker(connection, ct, DataId, DataServer, "Audit", now.AddMinutes(-5));
            await Column(connection, ct, "Audit", "Events", "int", 10, "2147483647", "1", "1", 100.0, now.AddMinutes(-5));
            await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);
            Assert.Equal(2, h.Deliverer.Outcomes.Count);
        });
    }

    private static Task RunLogged(NpgsqlConnection c, CancellationToken ct, DateTime at, string? note) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected) VALUES ($1,$2,$3,'identity_capacity',$4,1000,'SUCCESS',NULLIF($5, ''),1)",
            CollectionIdGenerator.Next(), DataId, DataServer, DarlingMcpTestData.Naive(at), note ?? "");

    /// <summary>#10247 review: a database RECOVERING (a restart or failover passing through) keeps its last scan, so an open alert neither clears nor
    /// fires again when the next snapshot says ONLINE. Only OFFLINE leaves a database out.</summary>
    [Fact]
    public async Task TheAlert_ForAColumnOnADatabaseRecovering_NeitherClearsNorFiresAgain_WhenItIsOnlineAgain()
    {
        var now = DateTime.UtcNow;
        var h = new DarlingSelfAlertTests.Harness { IdentityCapacityEnabled = true, Now = now };
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Parked", now.AddDays(-2));
            await Column(c, ct, "Parked", "Audit", "int", 10, "2147483647", "1", "1", 100.0, now.AddDays(-2));
            await State(c, ct, "Parked", "ONLINE", now.AddMinutes(-90));
        }, async (postgres, ct) =>
        {
            var e = h.Build();
            await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);
            Assert.Single(h.Deliverer.Outcomes);

            await using var connection = new NpgsqlConnection(_storeConnectionString);
            await connection.OpenAsync(ct);
            await State(connection, ct, "Parked", "RECOVERING", now.AddMinutes(-60));
            var recovering = await e.ReadIdentityCapacityAsync(postgres, DataId, ct);
            Assert.NotNull(recovering);
            Assert.Empty(recovering!.Omitted);
            Assert.Single(recovering.Columns);
            await e.ApplyIdentityCapacityAsync(DataId, DataServer, recovering, ct);

            await State(connection, ct, "Parked", "ONLINE", now.AddMinutes(-30));
            await e.ApplyIdentityCapacityAsync(DataId, DataServer, await e.ReadIdentityCapacityAsync(postgres, DataId, ct), ct);

            Assert.Empty(h.History.Records);
            Assert.Single(h.Deliverer.Outcomes);

            /* The "not yet scanned" listing clears nothing, so it keeps skipping a database in any state but ONLINE. */
            await ConfigRow(connection, ct, "Waiting", "ONLINE", now.AddDays(-20));
            await State(connection, ct, "Waiting", "RECOVERING", now.AddMinutes(-30));
            var listing = await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.All, now.AddHours(-168), now, 30, cancellationToken: ct);
            Assert.Empty(listing.Unscanned);
            Assert.Empty(listing.Omitted);
        });
    }

    /// <summary>#10247 review: when every scanned database is OFFLINE, the answer keeps its general message (databases still waiting for a scan, and
    /// the reasons for the ones skipped on purpose) and adds which databases were left out and when the state snapshot was taken.</summary>
    [Fact]
    public async Task WhenEveryScannedDatabaseIsOffline_TheToolKeepsItsGeneralMessage_AndSaysWhichAreOfflineAndAsOfWhen()
    {
        var now = DateTime.UtcNow;
        var snapshotAt = DarlingMcpTestData.TruncateToSeconds(now.AddMinutes(-10));
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Parked", now.AddDays(-2));
            await Column(c, ct, "Parked", "Audit", "int", 10, "2147483647", "1", "1", 100.0, now.AddDays(-2));
            await ConfigRow(c, ct, "Waiting", "ONLINE", now.AddDays(-1));
            await State(c, ct, "Parked", "OFFLINE", snapshotAt);
            await State(c, ct, "Waiting", "ONLINE", snapshotAt);
        }, async (postgres, ct) =>
        {
            var tool = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, DatabaseFilter.All, 200, null, ct));
            Assert.Equal("unavailable", tool.GetProperty("status").GetString());
            var message = tool.GetProperty("message").GetString()!;
            Assert.Contains("1 database not yet scanned (Waiting)", message, StringComparison.Ordinal);
            Assert.Contains("Parked", message, StringComparison.Ordinal);
            Assert.Contains("OFFLINE as of " + DateTime.SpecifyKind(snapshotAt, DateTimeKind.Utc).ToString("o", System.Globalization.CultureInfo.InvariantCulture), message, StringComparison.Ordinal);
        });
    }

    /// <summary>#7547, #10247 review: when every scanned database was dropped, the answer is the one it gave before the offline rule: the general
    /// message, nothing added.</summary>
    [Fact]
    public async Task WhenEveryScannedDatabaseWasDropped_TheToolAnswersWhatItAlwaysDid()
    {
        var now = DateTime.UtcNow;
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Gone", now.AddDays(-2));
            await Column(c, ct, "Gone", "Full", "int", 10, "2147483647", "1", "1", 100.0, now.AddDays(-2));
            await State(c, ct, "Gone", "ONLINE", now.AddDays(-3));
            await State(c, ct, "Sales", "ONLINE", now.AddMinutes(-10));
        }, async (postgres, ct) =>
        {
            var tool = Parse(await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, DataServer, 168, null, DatabaseFilter.All, 200, null, ct));
            Assert.Equal("unavailable", tool.GetProperty("status").GetString());
            var message = tool.GetProperty("message").GetString()!;
            Assert.StartsWith("No identity capacity scan in the 168-hour window ending ", message, StringComparison.Ordinal);
            Assert.EndsWith("is never scanned.", message, StringComparison.Ordinal);
            Assert.DoesNotContain("Gone", message, StringComparison.Ordinal);
        });
    }

    /// <summary>#7547 review: the listing of databases waiting or skipped keeps a database that a config capture newer than the database snapshot
    /// names, the way a marker newer than the snapshot is kept: it may have been created since the snapshot was taken.</summary>
    [Fact]
    public async Task ADatabaseOnlyAConfigCaptureNewerThanTheSnapshotNames_StaysListed_AsNotYetScanned()
    {
        var now = DateTime.UtcNow;
        await WithStoreAsync(async (c, ct) =>
        {
            await State(c, ct, "Sales", "ONLINE", now.AddMinutes(-10));
            await ConfigRow(c, ct, "Sales", "ONLINE", now.AddMinutes(-5));
            await ConfigRow(c, ct, "Created", "ONLINE", now.AddMinutes(-5));
        }, async (postgres, ct) =>
        {
            var read = await DarlingIdentityCapacityReader.ReadAsync(postgres, DataId, DatabaseFilter.All, now.AddHours(-168), now, 30, cancellationToken: ct);
            Assert.Equal(new[] { "Created", "Sales" }, read.Unscanned.Select(d => d.DatabaseName).ToArray());
        });
    }

    /// <summary>#7547 review: a fleet read anchored in the past judges the database snapshot at or before that time, so a database dropped
    /// after it still counts, the way the reader's own read at the same end counts it.</summary>
    [Fact]
    public async Task AFleetReadAtAPastTime_KeepsADatabaseDroppedAfterIt()
    {
        var now = DateTime.UtcNow;
        var past = now.AddDays(-1);
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Gone", past.AddHours(-2));
            await Column(c, ct, "Gone", "Full", "int", 10, "2147483647", "1", "1", 100.0, past.AddHours(-2));
            await Marker(c, ct, DataId, DataServer, "Sales", past.AddHours(-2));
            await Column(c, ct, "Sales", "Orders", "int", 10, "1600000000", "1", "1", 74.5, past.AddHours(-2));
            /* At the past time the server had both; since then it dropped Gone. */
            await State(c, ct, "Gone", "ONLINE", past.AddHours(-1));
            await State(c, ct, "Sales", "ONLINE", past.AddHours(-1));
            await State(c, ct, "Sales", "ONLINE", now.AddMinutes(-10));
        }, async (postgres, ct) =>
        {
            var then = await DarlingFleetReader.ReadIdentityCapacityAsync(postgres, past, ct);
            Assert.Equal(2, then[DataId].ColumnsAtBar);
            var today = await DarlingFleetReader.ReadIdentityCapacityAsync(postgres, now, ct);
            Assert.Equal(1, today[DataId].ColumnsAtBar);
        });
    }

    /// <summary>#7547: with no usable database snapshot to judge by (none, or older than its horizon), nothing is left out.</summary>
    [Fact]
    public async Task WithNoCurrentDatabaseSnapshot_NothingIsLeftOut()
    {
        var now = DateTime.UtcNow;
        await WithStoreAsync(async (c, ct) =>
        {
            await Marker(c, ct, DataId, DataServer, "Gone", now.AddDays(-2));
            await Column(c, ct, "Gone", "Full", "int", 10, "2147483647", "1", "1", 100.0, now.AddDays(-2));
            await State(c, ct, "Other", "ONLINE", now.AddHours(-10));
        }, async (postgres, ct) =>
        {
            var read = await DarlingIdentityCapacityReader.ReadNewestScansAsync(postgres, DataId, DatabaseFilter.All, now.AddHours(-168), now, 30, cancellationToken: ct);
            Assert.Equal(new[] { "Gone" }, read.Databases.Select(d => d.DatabaseName).ToArray());
            Assert.Single(read.Columns);
        });
    }
}
