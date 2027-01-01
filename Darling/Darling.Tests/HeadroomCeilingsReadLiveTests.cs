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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10533: the ceilings section of get_headroom_projection on a live scratch store, through the tool: a crossing with query and procedure
/// CPU gives ceilings whose crossing is cpu.headroom's reached_at_utc, no consumer rows give consumers_not_collected, zero deltas give
/// consumers_measured_zero, no crossing gives nothing_to_recommend, and a PostgreSQL target gives not_collected. The section's read timing
/// out gives failed and a caller's cancel propagates. The read ranks consumers over the hours with a CPU sample only, and two
/// procedures whose first 128 characters match stay two consumers.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomCeilingsReadLiveTests
{
    internal const string BoxServer = "darling-headroom-ceilings-box";
    private const string PostgresServer = "darling-headroom-ceilings-pg";
    internal static readonly int BoxId = ServerIdHelper.GetDeterministicHashCode(BoxServer);
    private static readonly int PostgresId = ServerIdHelper.GetDeterministicHashCode(PostgresServer);

    /* The clock: every read is anchored at as_of (a Monday), never the wall clock. */
    internal static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    internal static string AsOfText => AsOf.ToString("o", CultureInfo.InvariantCulture);
    internal static readonly DateTime From = AsOf.AddDays(-21);

    /// <summary>The first Wednesday 14:00 after as_of, where the 95% hour of the week is first projected.</summary>
    private static readonly DateTime Crossing = new(2026, 12, 2, 14, 0, 0, DateTimeKind.Utc);

    internal static Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task> body) =>
        WithStoreAsync(seed, (postgres, _, ct) => body(postgres, ct));

    /// <summary>The same store, with its connection string handed to <paramref name="body"/> (#11235), for a test that reaches the store
    /// through a listener of its own.</summary>
    internal static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, string, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the headroom ceilings live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using (var probe = new NpgsqlCommand("SELECT to_regclass('collect." + TimescaleSupport.PerfmonIntervalBaselineView + "') IS NULL", connection))
        {
            if (await probe.ExecuteScalarAsync(ct) is true)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, TimescaleSupport.CreateBaselineFallbackViewSql(TimescaleSupport.PerfmonIntervalBaselineView, TimescaleSupport.CreatePerfmonIntervalBaselineSql));
            }
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, BoxId, BoxServer, ct);
        var bodySucceeded = false;
        try
        {
            await seed(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Minute CPU rows over the lookback: <paramref name="peak"/>% of SQL Server CPU at Wednesday 14:00, 40% at every other hour,
    /// other processes at 10%, and 8 CPUs counted each hour.</summary>
    internal static async Task CpuAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server, int peak)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t,
       CASE WHEN extract(dow FROM t) = 3 AND extract(hour FROM t) = 14 THEN $5 ELSE 40 END, 10
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            serverId, server, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), peak);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + ($1::bigint % 10 + 10) % 10, t, $1, $2, 960, 8, 8, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
            serverId, server, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf));
    }

    /// <summary>Query and procedure CPU at every lookback hour, collected at half past: at Wednesday 14:00 query 0x02 holds 70% and 0x01
    /// 30% of the query CPU, and procedure db.dbo.p_big 70% and db.dbo.p_small 30% of the procedure CPU. Every other hour has a small query
    /// 0x09. <paramref name="scale"/> 0 makes every delta a measured zero.</summary>
    internal static async Task ConsumersAsync(NpgsqlConnection c, CancellationToken ct, long scale)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 10 + p.n, t + interval '30 minutes', $1, $2, 'db', p.q, '0x0' || p.n::text, p.cpu * $5, p.cpu * $5, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, '0x01', 30000000::bigint), (2, '0x02', 70000000::bigint), (3, '0x09', 1000000::bigint)) AS p(n, q, cpu)
WHERE (extract(dow FROM t) = 3 AND extract(hour FROM t) = 14) = (p.q <> '0x09')",
            BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), scale);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 10 + p.n, t + interval '30 minutes', $1, $2, 'db', 'dbo', p.o, '0x1' || p.n::text, p.cpu * $5, p.cpu * $5, 4, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, 'p_small', 30000000::bigint), (2, 'p_big', 70000000::bigint)) AS p(n, o, cpu)
WHERE extract(dow FROM t) = 3 AND extract(hour FROM t) = 14",
            BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf), scale);
    }

    /// <summary>The <see cref="ConsumersAsync"/> scale at which the crossing hour's consumer CPU covers SQL Server's CPU in that hour.</summary>
    internal const long CoveringScale = 274;

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    internal static async Task<JsonElement> ProjectAsync(NpgsqlDataSource postgres, string server, CancellationToken ct, string? asOf = null)
    {
        var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, server, lookback_days: 21, as_of: asOf ?? AsOfText, cancellationToken: ct));
        Assert.False(root.TryGetProperty("status", out _), root.ToString());
        return root;
    }

    [Fact]
    public async Task ACrossingGivesCeilingsAtTheHeadroomDate()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* Each kind's CPU at the crossing hour, 100 s x 274 = 27,400 s, is a little over SQL Server's 95% of 8 CPUs for an hour
               (27,360 s), so the captured consumers explain all of SQL Server's CPU there and a removal takes its full share (#10686). */
            await CpuAsync(c, ct, BoxId, BoxServer, 95);
            await ConsumersAsync(c, ct, CoveringScale);
        }, async (postgres, ct) =>
        {
            var root = await ProjectAsync(postgres, BoxServer, ct);
            var headroom = root.GetProperty("cpu").GetProperty("headroom");
            Assert.Equal("reached_at_today", headroom.GetProperty("state").GetString());
            var ceilings = root.GetProperty("ceilings");
            Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
            Assert.Equal(headroom.GetProperty("reached_at_utc").GetString(), ceilings.GetProperty("crossing_utc").GetString());
            Assert.Equal(Crossing, DateTime.Parse(ceilings.GetProperty("crossing_utc").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal));
            Assert.Equal(0, ceilings.GetProperty("attribution_unknown_hours_of_week").GetInt32());

            // Each share is of its own kind's CPU, and the small query at other hours of the week is not read.
            var consumers = ceilings.GetProperty("consumers").EnumerateArray().ToList();
            Assert.Equal(4, consumers.Count);
            Assert.DoesNotContain(consumers, x => x.GetProperty("key").GetString() == "0x09");
            var big = Assert.Single(consumers, x => x.GetProperty("key").GetString() == "0x02");
            Assert.Equal(70.0, big.GetProperty("share_of_kind_cpu_percent").GetDouble());
            Assert.True(big.GetProperty("clears").GetBoolean());
            Assert.Equal(3 * 70_000.0 * CoveringScale, big.GetProperty("cpu_ms").GetDouble());
            var procedure = Assert.Single(consumers, x => x.GetProperty("key").GetString() == "db.dbo.p_small");
            Assert.Equal("procedure", procedure.GetProperty("kind").GetString());
            Assert.Equal(30.0, procedure.GetProperty("share_of_kind_cpu_percent").GetDouble());
            Assert.Equal(3, ceilings.GetProperty("split").GetProperty("hours").GetInt32());
        });
    }

    [Fact]
    public async Task NoConsumerRowsIsConsumersNotCollected()
    {
        await WithStoreAsync((c, ct) => CpuAsync(c, ct, BoxId, BoxServer, 95), async (postgres, ct) =>
        {
            var ceilings = (await ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            Assert.Equal("consumers_not_collected", ceilings.GetProperty("state").GetString());
            Assert.Empty(ceilings.GetProperty("consumers").EnumerateArray());
            Assert.Equal(3, ceilings.GetProperty("split").GetProperty("hours").GetInt32());
        });
    }

    [Fact]
    public async Task ZeroDeltasAreConsumersMeasuredZero()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer, 95);
            await ConsumersAsync(c, ct, 0);
        }, async (postgres, ct) =>
        {
            var ceilings = (await ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            Assert.Equal("consumers_measured_zero", ceilings.GetProperty("state").GetString());
            Assert.Empty(ceilings.GetProperty("consumers").EnumerateArray());
            Assert.Equal(1, ceilings.GetProperty("attribution_unknown_hours_of_week").GetInt32());
        });
    }

    [Fact]
    public async Task NoCrossingIsNothingToRecommend()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer, 60);
            await ConsumersAsync(c, ct, 1);
        }, async (postgres, ct) =>
        {
            var root = await ProjectAsync(postgres, BoxServer, ct);
            Assert.Equal(JsonValueKind.Null, root.GetProperty("cpu").GetProperty("headroom").GetProperty("reached_at_utc").ValueKind);
            var ceilings = root.GetProperty("ceilings");
            Assert.Equal("nothing_to_recommend", ceilings.GetProperty("state").GetString());
            Assert.True(ceilings.GetProperty("nothing_to_recommend").GetBoolean());
            Assert.Equal("No change needed for 1.0x queries within 4 weeks: the limit is not reached.", ceilings.GetProperty("sentence").GetString());
            Assert.Empty(ceilings.GetProperty("consumers").EnumerateArray());
        });
    }

    [Fact]
    public async Task APostgreSqlTargetIsNotCollected()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(c, PostgresId, PostgresServer, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", PostgresId);
            await CpuAsync(c, ct, PostgresId, PostgresServer, 95);
        }, async (postgres, ct) =>
        {
            var ceilings = (await ProjectAsync(postgres, PostgresServer, ct)).GetProperty("ceilings");
            Assert.Equal("not_collected", ceilings.GetProperty("state").GetString());
            Assert.StartsWith(PostgresServer + " runs ", ceilings.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>Minute SQL Server CPU rows over one hour starting at <paramref name="hour"/> only, so that is the one hour the engine can match.</summary>
    private static Task CpuHourAsync(NpgsqlConnection c, CancellationToken ct, DateTime hour) => DarlingMcpTestData.ExecAsync(c, ct,
        @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + 7, t, $1, $2, t, 90, 5
FROM generate_series($3::timestamp, $3::timestamp + interval '59 minutes', interval '1 minute') AS t",
        BoxId, BoxServer, DarlingMcpTestData.Naive(hour));

    [Fact]
    public async Task TheTopConsumersAreRankedOverHoursWithACpuSampleOnly()
    {
        var matched = new DateTime(2026, 11, 25, 14, 0, 0, DateTimeKind.Utc);
        var gap = new DateTime(2026, 11, 18, 14, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, matched);

            /* 25 queries with far more CPU, all of it in an hour with no CPU sample (a CPU collection gap), and one smaller query in the
               matched hour. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM $3::timestamp)::bigint * 100 + n, $3::timestamp + interval '30 minutes', $1, $2, 'db', '0xA' || lpad(n::text, 2, '0'), '0xA' || n::text, 900000000, 900000000, 10, 3600
FROM generate_series(1, 25) AS n",
                BoxId, BoxServer, DarlingMcpTestData.Naive(gap));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES (extract(epoch FROM $3::timestamp)::bigint * 100 + 99, $3::timestamp + interval '30 minutes', $1, $2, 'db', '0xB01', '0xB01', 1000000, 1000000, 10, 3600)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(matched));
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadCeilingsAsync(postgres, BoxId, From, AsOf, [gap, matched], DarlingHeadroomReader.CeilingsConsumersPerKind, 30, ct);
            Assert.Equal(matched, Assert.Single(read.Split).HourUtc);
            var listed = Assert.Single(read.Consumers, x => !x.Rest);
            Assert.Equal("0xB01", listed.Key);
            Assert.Equal(matched, listed.HourUtc);
            Assert.Equal(1000.0, listed.CpuMs);
            Assert.DoesNotContain(read.Consumers, x => x.HourUtc == gap);
        });
    }

    [Fact]
    public async Task ARowCollectedExactlyAtTheWindowStartWithAnIntervalIsNotAConsumerSample()
    {
        /* #10899: a window starting 20 minutes into its first hour. Collected at the window start over 900 s, every second of its interval
           is before the window, so the hour has no consumer row at all, not a measured zero. */
        var start = From.AddMinutes(20);
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, From);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES (extract(epoch FROM $3::timestamp)::bigint * 100 + 98, $3::timestamp, $1, $2, 'db', '0xC01', '0xC01', 9000000, 9000000, 10, 900)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(start));
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadCeilingsAsync(postgres, BoxId, start, AsOf, [From], DarlingHeadroomReader.CeilingsConsumersPerKind, 30, ct);
            Assert.DoesNotContain(read.Consumers, x => x.HourUtc == From);
        });
    }

    [Fact]
    public async Task TheLastHourCountsOnlyThePartOfALongDeltaInsideThatHour()
    {
        /* #10899: as_of 14:40, so the last hour is the 40 minutes [14:00, 14:40). One CPU busy for the 59 minutes before as_of after a missed
           poll: 40 of its 59 minutes are inside the last hour, 2,400 s of its 3,540 s. */
        var hour = new DateTime(2026, 11, 25, 14, 0, 0, DateTimeKind.Utc);
        var end = hour.AddMinutes(40);
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, hour);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES (extract(epoch FROM $3::timestamp)::bigint * 100 + 97, $3::timestamp, $1, $2, 'db', '0xC02', '0xC02', 3540000000, 3540000000, 10, 3540)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(end));
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadCeilingsAsync(postgres, BoxId, From, end, [hour], DarlingHeadroomReader.CeilingsConsumersPerKind, 30, ct);
            var listed = Assert.Single(read.Consumers, x => !x.Rest);
            Assert.Equal("0xC02", listed.Key);
            Assert.Equal(2_400_000.0, listed.CpuMs, 6);
        });
    }

    [Fact]
    public async Task AWindowStartOnTheHourCountsItsFirstHoursRowsWhole()
    {
        /* #10910: the window starts at 14:00, on the hour, so 14:00 is a whole hour. A row collected at 14:05 over 900 s holds the CPU of
           (13:50, 14:05], which reaches back before the start, and counts whole, as the hour's rollup bucket counts it: 9,000 ms. */
        var hour = new DateTime(2026, 11, 25, 14, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, hour);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES (extract(epoch FROM $3::timestamp)::bigint * 100 + 96, $3::timestamp, $1, $2, 'db', '0xC03', '0xC03', 9000000, 9000000, 10, 900)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(hour.AddMinutes(5)));
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadCeilingsAsync(postgres, BoxId, hour, AsOf, [hour], DarlingHeadroomReader.CeilingsConsumersPerKind, 30, ct);
            var listed = Assert.Single(read.Consumers, x => !x.Rest);
            Assert.Equal("0xC03", listed.Key);
            Assert.Equal(9_000.0, listed.CpuMs, 6);
        });
    }

    [Fact]
    public async Task AnUnmeasuredCoverageWithAWindowInsideOneClockHourReadsTheRawRowsInTheWindowOnce()
    {
        /* #10910: the window [14:10, 14:40] holds no whole hour, and the store holds the io hourly with its coverage not measured. The read
           takes the raw rows alone: 0xD01 at 14:30 counts once, and 0xD02 at 14:50, after the window end, is not read. A stitched read
           there would read its lower raw arm from 14:10 to the next hour, past the end, beside an upper raw arm from 14:00. */
        var hour = new DateTime(2026, 11, 25, 14, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, hour);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES (extract(epoch FROM $3::timestamp)::bigint * 100 + 95, $3::timestamp + interval '30 minutes', $1, $2, 'db', '0xD01', '0xD01', 3000000, 3000000, 10, 300),
       (extract(epoch FROM $3::timestamp)::bigint * 100 + 94, $3::timestamp + interval '50 minutes', $1, $2, 'db', '0xD02', '0xD02', 5000000, 5000000, 10, 300)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(hour));
            await DarlingMcpTestData.ExecAsync(c, ct, MaterializedRollup(TimescaleSupport.CreateQueryStatsIoHourlySql));
        }, async (postgres, ct) =>
        {
            var unmeasured = new RollupCoverage(
                new System.Collections.Generic.Dictionary<string, DateTime>(StringComparer.Ordinal),
                new System.Collections.Generic.Dictionary<string, DateTime>(StringComparer.Ordinal));
            var read = await DarlingHeadroomReader.ReadCeilingsAsync(
                postgres, BoxId, hour.AddMinutes(10), hour.AddMinutes(40), [hour], DarlingHeadroomReader.CeilingsConsumersPerKind, 30,
                (_, _) => ValueTask.FromResult(unmeasured), ct);
            var listed = Assert.Single(read.Consumers, x => !x.Rest);
            Assert.Equal("0xD01", listed.Key);
            Assert.Equal(3_000.0, listed.CpuMs, 6);
        });
    }

    [Fact]
    public async Task TwoProceduresWhoseNamesShareTheirFirst128CharactersStayTwoConsumers()
    {
        var matched = new DateTime(2026, 11, 25, 14, 0, 0, DateTimeKind.Utc);
        var stem = new string('p', 140);
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuHourAsync(c, ct, matched);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM $3::timestamp)::bigint * 100 + p.n, $3::timestamp + interval '30 minutes', $1, $2, 'db', 'dbo', $4 || p.suffix, '0x1' || p.n::text, p.cpu, p.cpu, 4, 3600
FROM (VALUES (1, '_a', 30000000::bigint), (2, '_b', 70000000::bigint)) AS p(n, suffix, cpu)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(matched), stem);
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadCeilingsAsync(postgres, BoxId, From, AsOf, [matched], DarlingHeadroomReader.CeilingsConsumersPerKind, 30, ct);
            var listed = read.Consumers.Where(x => !x.Rest).OrderBy(x => x.Key, StringComparer.Ordinal).ToList();
            Assert.Equal(new[] { "db.dbo." + stem + "_a", "db.dbo." + stem + "_b" }, listed.Select(x => x.Key));
            Assert.Equal(new[] { 30_000.0, 70_000.0 }, listed.Select(x => x.CpuMs));
            Assert.All(listed, x => Assert.Equal(("db.dbo." + stem)[..DarlingHeadroomReader.CeilingsLabelLength], x.Label));
        });
    }

    /// <summary>A store's io hourly materialized from the raw rows as a table, so a store without TimescaleDB holds it.</summary>
    internal static string MaterializedRollup(string createSql) =>
        createSql
            .Replace("CREATE MATERIALIZED VIEW IF NOT EXISTS", "CREATE TABLE", StringComparison.Ordinal)
            .Replace("WITH (timescaledb.continuous) AS", "AS", StringComparison.Ordinal)
            .Replace("WITH NO DATA", "", StringComparison.Ordinal)
            .Replace("time_bucket('1 hour', collection_time)", "date_trunc('hour', collection_time)", StringComparison.Ordinal);

    /// <summary>A TimescaleDB store's coverage: every rollup present, the legacy hourlies empty, and the interval and io hourlies holding the
    /// buckets from <paramref name="floor"/> to below <paramref name="ceiling"/>.</summary>
    internal static Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> CoverageOf(DateTime floor, DateTime ceiling, DateTime? queryStatsOldest = null)
    {
        string[] views =
        [
            TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView,
            TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView,
        ];
        var coverage = new RollupCoverage(
            views.ToDictionary(v => v, _ => DarlingMcpTestData.Naive(floor), StringComparer.Ordinal),
            HeadroomPlanRiskTestData.RawOldest(queryStatsOldest),
            RollupAvailability.All,
            views.ToDictionary(v => v, _ => DarlingMcpTestData.Naive(ceiling), StringComparer.Ordinal));
        return (_, _) => ValueTask.FromResult(coverage);
    }

    /// <summary>#10686: raw retention keeps 4 days of query_stats and procedure_stats, so a crossing hour 10 days back is answered from the
    /// io hourlies, and an hour above the hourlies' refresh ceiling from the raw rows, each hour from one source only.</summary>
    [Fact]
    public async Task ACrossingHourOlderThanRawRetentionListsItsConsumersFromTheHourlies()
    {
        var old = new DateTime(2026, 11, 18, 14, 0, 0, DateTimeKind.Utc);
        var edge = new DateTime(2026, 11, 29, 10, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer, 95);
            await ConsumersAsync(c, ct, 1);
            await DarlingMcpTestData.ExecAsync(c, ct, MaterializedRollup(TimescaleSupport.CreateQueryStatsIoHourlySql));
            await DarlingMcpTestData.ExecAsync(c, ct, MaterializedRollup(TimescaleSupport.CreateProcedureStatsIoHourlySql));
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.query_stats WHERE collection_time < $1", DarlingMcpTestData.Naive(AsOf.AddDays(-4)));
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.procedure_stats WHERE collection_time < $1", DarlingMcpTestData.Naive(AsOf.AddDays(-4)));
        }, async (postgres, ct) =>
        {
            /* The hourlies serve the buckets below as_of less 2 days; the edge hour sits above that and is still in both the raw rows and
               the hourly table, so reading it from both would double it. */
            var read = await DarlingHeadroomReader.ReadCeilingsAsync(
                postgres, BoxId, From, AsOf, [old, edge], DarlingHeadroomReader.CeilingsConsumersPerKind, 30, CoverageOf(From, AsOf.AddDays(-2)), ct);
            Assert.Equal(new[] { old, edge }, read.Split.Select(s => s.HourUtc));
            var listed = read.Consumers.Where(x => !x.Rest)
                .OrderBy(x => x.HourUtc).ThenBy(x => x.Kind, StringComparer.Ordinal).ThenBy(x => x.Key, StringComparer.Ordinal)
                .Select(x => FormattableString.Invariant($"{x.HourUtc:MM-dd HH} {x.Kind} {x.Key} {x.CpuMs}"));
            Assert.Equal(
                new[]
                {
                    "11-18 14 procedure db.dbo.p_big 70000", "11-18 14 procedure db.dbo.p_small 30000",
                    "11-18 14 query 0x01 30000", "11-18 14 query 0x02 70000",
                    "11-29 10 query 0x09 1000",
                },
                listed);
        });
    }

    /// <summary>#14205: the stitched statements give the raw statements' rows for hours inside the rollup, at both its edges, given twice,
    /// and outside the window, with the rollup's hours inside the window and past both its ends.</summary>
    [Fact]
    public async Task TheStitchedConsumersMatchTheRawOnes_AtTheRollupsEdges_WithARepeatedHourAndHoursOutsideTheWindow()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await ConsumersAsync(c, ct, 1);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT 880000000 + n, t, $1, $2, 'db', '0x0A', '0x0A', 5000000, 5000000, 10, 300
FROM (VALUES (1, $3::timestamp - interval '30 minutes'), (2, $3::timestamp + interval '90 minutes'), (3, $4::timestamp + interval '30 minutes')) AS v(n, t)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(From), DarlingMcpTestData.Naive(AsOf));
            await DarlingMcpTestData.ExecAsync(c, ct, MaterializedRollup(TimescaleSupport.CreateQueryStatsIoHourlySql));
            await DarlingMcpTestData.ExecAsync(c, ct, MaterializedRollup(TimescaleSupport.CreateProcedureStatsIoHourlySql));
        }, async (postgres, ct) =>
        {
            var crossing = new DateTime(2026, 11, 25, 14, 0, 0, DateTimeKind.Utc);
            var top = AsOf.AddDays(-2);
            DateTime[] hours =
            [
                From.AddHours(-1), From, From.AddHours(1), From.AddHours(1), crossing, top.AddHours(-1), top, AsOf.AddHours(-1), AsOf, AsOf.AddHours(1),
            ];

            async Task<List<string>> RowsAsync(string sql, DateTime start, (DateTime From, DateTime To)? rollup)
            {
                await using var command = postgres.CreateCommand(sql);
                command.Parameters.AddWithValue(BoxId);
                command.Parameters.AddWithValue(DarlingMcpTestData.Naive(start));
                command.Parameters.AddWithValue(DarlingMcpTestData.Naive(AsOf));
                command.Parameters.AddWithValue(hours.Select(DarlingMcpTestData.Naive).ToArray());
                command.Parameters.AddWithValue(1);
                if (rollup is { } r)
                {
                    command.Parameters.AddWithValue(DarlingMcpTestData.Naive(r.From));
                    command.Parameters.AddWithValue(DarlingMcpTestData.Naive(r.To));
                }

                var rows = new List<string>();
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    var key = reader.GetBoolean(2) ? "rest" : reader.GetString(1);
                    rows.Add(FormattableString.Invariant($"{reader.GetDateTime(0):MM-dd HH} {key} {reader.GetDouble(3)}"));
                }

                return rows;
            }

            /* A start inside the first hour leaves that hour to the raw rows. A start on the hour lets the rollup's hours pass both ends. */
            foreach (var (start, rollup) in new[]
                     {
                         (From.AddMinutes(20), (From.AddHours(1), top)),
                         (From, (From.AddHours(-2), AsOf.AddHours(2))),
                     })
            {
                foreach (var (raw, stitched, relation) in new[]
                         {
                             (DarlingHeadroomReader.CeilingsQuerySql, DarlingHeadroomReader.CeilingsQueryStitchedSql, TimescaleSupport.QueryStatsIoHourlyView),
                             (DarlingHeadroomReader.CeilingsProcedureSql, DarlingHeadroomReader.CeilingsProcedureStitchedSql, TimescaleSupport.ProcedureStatsIoHourlyView),
                         })
                {
                    var expected = await RowsAsync(raw, start, null);
                    Assert.NotEmpty(expected);
                    Assert.Equal(expected, await RowsAsync(stitched.Replace("$ROLLUP$", "collect." + relation + " AS f", StringComparison.Ordinal), start, rollup));
                }
            }
        });
    }

    /// <summary>#10686: where the rollup coverage is not measured (a failed probe), the io hourlies alone answer, as the PerfCast consumer
    /// reads read them, so a crossing hour 11 days back, past raw retention, still lists its consumers, and each hour is read once.</summary>
    [Fact]
    public async Task AnUnmeasuredCoverageReadsTheIoHourliesAloneWhereTheStoreHoldsThem()
    {
        var old = new DateTime(2026, 11, 18, 14, 0, 0, DateTimeKind.Utc);
        var edge = new DateTime(2026, 11, 29, 10, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer, 95);
            await ConsumersAsync(c, ct, 1);
            await DarlingMcpTestData.ExecAsync(c, ct, MaterializedRollup(TimescaleSupport.CreateQueryStatsIoHourlySql));
            await DarlingMcpTestData.ExecAsync(c, ct, MaterializedRollup(TimescaleSupport.CreateProcedureStatsIoHourlySql));
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.query_stats WHERE collection_time < $1", DarlingMcpTestData.Naive(AsOf.AddDays(-4)));
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.procedure_stats WHERE collection_time < $1", DarlingMcpTestData.Naive(AsOf.AddDays(-4)));
        }, async (postgres, ct) =>
        {
            var unmeasured = new RollupCoverage(
                new System.Collections.Generic.Dictionary<string, DateTime>(StringComparer.Ordinal),
                new System.Collections.Generic.Dictionary<string, DateTime>(StringComparer.Ordinal));
            var read = await DarlingHeadroomReader.ReadCeilingsAsync(
                postgres, BoxId, From, AsOf, [old, edge], DarlingHeadroomReader.CeilingsConsumersPerKind, 30, (_, _) => ValueTask.FromResult(unmeasured), ct);
            Assert.Equal(new[] { old, edge }, read.Split.Select(s => s.HourUtc));
            var listed = read.Consumers.Where(x => !x.Rest)
                .OrderBy(x => x.HourUtc).ThenBy(x => x.Kind, StringComparer.Ordinal).ThenBy(x => x.Key, StringComparer.Ordinal)
                .Select(x => FormattableString.Invariant($"{x.HourUtc:MM-dd HH} {x.Kind} {x.Key} {x.CpuMs}"));
            Assert.Equal(
                new[]
                {
                    "11-18 14 procedure db.dbo.p_big 70000", "11-18 14 procedure db.dbo.p_small 30000",
                    "11-18 14 query 0x01 30000", "11-18 14 query 0x02 70000",
                    "11-29 10 query 0x09 1000",
                },
                listed);
        });
    }

    /// <summary>#11026: with the coverage not measured and every raw row gone, only the io hourly holds the window's first hour. A start
    /// one tick (100 ns) past that hour is on the hour to the SQL, and the fallback cuts it the same way, so its whole hours start at that
    /// hour and its 0x09 query is listed from the hourly.</summary>
    [Fact]
    public async Task AnUnmeasuredCoverageWithAStartOneTickPastTheHourReadsThatHourFromTheIoHourly()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer, 95);
            await ConsumersAsync(c, ct, 1);
            await DarlingMcpTestData.ExecAsync(c, ct, MaterializedRollup(TimescaleSupport.CreateQueryStatsIoHourlySql));
            await DarlingMcpTestData.ExecAsync(c, ct, MaterializedRollup(TimescaleSupport.CreateProcedureStatsIoHourlySql));
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.query_stats");
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.procedure_stats");
        }, async (postgres, ct) =>
        {
            var unmeasured = new RollupCoverage(
                new System.Collections.Generic.Dictionary<string, DateTime>(StringComparer.Ordinal),
                new System.Collections.Generic.Dictionary<string, DateTime>(StringComparer.Ordinal));
            var read = await DarlingHeadroomReader.ReadCeilingsAsync(
                postgres, BoxId, From.AddTicks(1), AsOf, [From], DarlingHeadroomReader.CeilingsConsumersPerKind, 30, (_, _) => ValueTask.FromResult(unmeasured), ct);
            var listed = read.Consumers.Where(x => !x.Rest)
                .Select(x => FormattableString.Invariant($"{x.HourUtc:MM-dd HH} {x.Kind} {x.Key} {x.CpuMs}"));
            Assert.Equal(new[] { "11-09 00 query 0x09 1000" }, listed);
        });
    }

    /// <summary>#10686: ten procedures with long escaped labels are cut to the section's byte share, one fewer at a time, and the cut is
    /// counted and said. A short list is not cut.</summary>
    [Fact]
    public void LongEscapedLabelsAreCutToTheSectionsShareWithANote()
    {
        var label = new string('\u00e9', DarlingHeadroomReader.CeilingsLabelLength);
        var consumers = Enumerable.Range(0, 10)
            .Select(i => new PerformanceMonitor.Analysis.PerfCast.ConsumerCeiling(
                "procedure", "db.dbo." + label + i.ToString(CultureInfo.InvariantCulture), label, 1000.0 - i, 10.0, null, true,
                "If this procedure cost nothing and the rest of the hour kept its shape, the limit is not reached within 4 weeks, from 12-02 14:00 UTC."))
            .ToList();
        var result = new PerformanceMonitor.Analysis.PerfCast.CeilingsResult("ceilings", false, Crossing, 3, 0, "The limit is first reached at 12-02 14:00 UTC.", null, consumers, 2);

        var cut = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(result, DarlingMcpHeadroomCeilings.SectionBytes), McpHelpers.JsonOptions);
        Assert.True(JsonSerializer.SerializeToUtf8Bytes(cut, McpHelpers.JsonOptions).Length <= DarlingMcpHeadroomCeilings.SectionBytes);
        int shown = cut.GetProperty("consumers").GetArrayLength();
        Assert.InRange(shown, 1, 9);
        Assert.Equal(2 + 10 - shown, cut.GetProperty("consumers_left_off").GetInt32());
        Assert.Contains(FormattableString.Invariant($"listed {shown} of the 10 consumers"), cut.GetProperty("consumers_note").GetString(), StringComparison.Ordinal);

        var whole = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(result with { Consumers = consumers.Take(2).ToList() }, DarlingMcpHeadroomCeilings.SectionBytes), McpHelpers.JsonOptions);
        Assert.Equal(2, whole.GetProperty("consumers").GetArrayLength());
        Assert.Equal(JsonValueKind.Null, whole.GetProperty("consumers_note").ValueKind);
    }

    /// <summary>#10677: the engine listed 10 consumers and left 2 off, and the reply cuts the list to none. The sentence keeps its lead
    /// consumer and drops the engine's count, so the section says one count of the consumers left off, and it is consumers_left_off. The
    /// list the reply does not cut keeps the engine's sentence whole.</summary>
    [Fact]
    public void AListCutToNoConsumer_SaysOneLeftOffCount_AndItIsConsumersLeftOff()
    {
        var consumers = Enumerable.Range(0, 10)
            .Select(i => new PerformanceMonitor.Analysis.PerfCast.ConsumerCeiling(
                "procedure", "db.dbo.p" + i.ToString(CultureInfo.InvariantCulture), "db.dbo.p" + i.ToString(CultureInfo.InvariantCulture), 1000.0 - i, 10.0, null, true,
                "If this procedure cost nothing and the rest of the hour kept its shape, the limit is not reached within 4 weeks, from 12-02 14:00 UTC."))
            .ToList();
        const string lead = "The limit is first reached at 12-02 14:00 UTC. If procedure db.dbo.p0 cost nothing and the rest of the hour kept its shape, the limit is not reached within 4 weeks.";
        const string unknown = " 1 of the 3 crossing hours of the week has no hour with both a SQL Server CPU sample and consumer CPU above zero, so attribution there is unknown and no ceiling lowers it.";
        var result = new PerformanceMonitor.Analysis.PerfCast.CeilingsResult("ceilings", false, Crossing, 3, 1,
            lead + " 2 more were left off the list." + unknown, null, consumers, 2);

        var cut = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(result, 0, floor: 0), McpHelpers.JsonOptions);
        Assert.Equal(0, cut.GetProperty("consumers").GetArrayLength());
        Assert.Equal(12, cut.GetProperty("consumers_left_off").GetInt32());
        var sentence = cut.GetProperty("sentence").GetString()!;
        var note = cut.GetProperty("consumers_note").GetString()!;
        Assert.Equal(lead + unknown, sentence);
        Assert.Equal(1, System.Text.RegularExpressions.Regex.Count(sentence + " " + note, "left off"));
        Assert.Contains("so consumers_left_off counts 12 consumers left off the list.", note, StringComparison.Ordinal);

        var whole = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(result, DarlingMcpHeadroomCeilings.SectionBytes, floor: 0), McpHelpers.JsonOptions);
        Assert.Equal(10, whole.GetProperty("consumers").GetArrayLength());
        Assert.Equal(result.Sentence, whole.GetProperty("sentence").GetString());
        Assert.Equal(2, whole.GetProperty("consumers_left_off").GetInt32());
    }

    [Fact]
    public async Task ATimedOutReadIsFailedAndACancelPropagates()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, BoxServer, 95);
            await ConsumersAsync(c, ct, 1);
        }, async (postgres, ct) =>
        {
            var answer = await DarlingMcpHeadroomTools.ComputeProjectionAsync(postgres, BoxServer, 21, 28, 1.0, null, AsOfText, NameClash.StoredNameWins, ct);
            var computed = Assert.IsType<DarlingMcpHeadroomTools.HeadroomComputation>(answer.Computation);
            var windowEnd = computed.WindowEnd;

            /* Another session holds query_stats, so the ceilings read waits on its lock until the 1 s command deadline. */
            await using var holder = await postgres.OpenConnectionAsync(ct);
            await using var tx = await holder.BeginTransactionAsync(ct);
            await using (var lockCommand = new NpgsqlCommand("LOCK TABLE collect.query_stats IN ACCESS EXCLUSIVE MODE", holder, tx))
            {
                await lockCommand.ExecuteNonQueryAsync(ct);
            }

            var node = JsonSerializer.SerializeToElement(await DarlingMcpHeadroomCeilings.ReadAsync(
                postgres, BoxId, BoxServer, windowEnd, 21, 28, computed.Projection, 1, null, ct));
            Assert.Equal("failed", node.GetProperty("state").GetString());
            Assert.Equal(0, node.GetProperty("consumers").GetArrayLength());
            Assert.Equal(JsonValueKind.Null, node.GetProperty("split").ValueKind);
            Assert.Equal("The ceilings read timed out after 1 s, so no ceilings are given. The CPU answer is complete.", node.GetProperty("sentence").GetString());
            await tx.RollbackAsync(ct);

            using var cancelled = new CancellationTokenSource();
            await cancelled.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => DarlingMcpHeadroomCeilings.ReadAsync(
                postgres, BoxId, BoxServer, windowEnd, 21, 28, computed.Projection, 30, null, cancelled.Token));
        });
    }
}
