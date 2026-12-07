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
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10677 item 8: the ceilings section of get_headroom_projection through the tool on a live scratch store. A server that went from 4 to 8
/// CPUs inside the lookback has its old hours' SQL Server CPU time bounded at 4. More than 25 queries at the crossing list 10, the rest of
/// the 25 counted as left off and every query past 25 counted in each share. A crossing reached only with growth gives ceilings at the
/// multiplier applied. An as_of read takes a consumer row collected at as_of and leaves out every row after it. A mid-hour as_of bounds
/// the last hour's SQL Server CPU time at the part of it inside the window (#10885). A consumer row collected just after the window start
/// counts only the part of its sample interval inside the window (#10892).
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomCeilingsCountsAndEdgesLiveTests
{
    private static readonly int BoxId = HeadroomCeilingsReadLiveTests.BoxId;
    private const string BoxServer = HeadroomCeilingsReadLiveTests.BoxServer;

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static DateTime Utc(string text) =>
        DateTime.Parse(text, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);

    [Fact]
    public async Task AServerThatScaledInsideTheLookback_BoundsEachOldHourAtItsOwnCpuCount()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            /* 95% of SQL Server CPU at each Wednesday 14:00, on 4 CPUs until 11-12 and 8 after, so the 11-11 crossing hour ran on 4. Query
               0x02 holds 3,990 s of CPU in each crossing hour (57 x 70 s), and every query 5,700 s. SQL Server's CPU time over the three
               crossing hours is 13,680 s at 4 CPUs plus 2 x 27,360 s at 8, 68,400 s, more than the queries' 17,100 s, so the bound decides:
               removing 0x02 takes 11,970 / 68,400 = 17.5% of the 95% hour, 78.4%, under the 80% limit. At today's 8 CPUs in every hour the
               bound is 82,080 s, the removal takes 14.6% and leaves 81.1%, which does not clear. */
            await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 95);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "UPDATE collect.cpu_scheduler_stats SET cpu_count = 4, scheduler_count = 4 WHERE server_id = $1 AND collection_time < $2",
                BoxId, DarlingMcpTestData.Naive(new DateTime(2026, 11, 12, 0, 0, 0, DateTimeKind.Utc)));
            await HeadroomCeilingsReadLiveTests.ConsumersAsync(c, ct, 57);
        }, async (postgres, ct) =>
        {
            var root = await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct);
            var cpu = root.GetProperty("cpu");
            Assert.Equal(8, cpu.GetProperty("today_cpu_count").GetInt32());
            Assert.Equal("reached_at_today", cpu.GetProperty("headroom").GetProperty("state").GetString());
            var ceilings = root.GetProperty("ceilings");
            Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
            var consumers = ceilings.GetProperty("consumers").EnumerateArray().ToList();
            var big = Assert.Single(consumers, x => x.GetProperty("key").GetString() == "0x02");
            Assert.True(big.GetProperty("clears").GetBoolean(), ceilings.ToString());
            Assert.Equal(JsonValueKind.Null, big.GetProperty("crossing_utc").ValueKind);
            var small = Assert.Single(consumers, x => x.GetProperty("key").GetString() == "0x01");
            Assert.False(small.GetProperty("clears").GetBoolean());
        });
    }

    [Fact]
    public async Task ThirtyQueriesAtTheCrossing_ListTen_LeaveOffFifteen_AndCountTheRestInEveryShare()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            /* Query 0xCnn holds nn s of CPU in each Wednesday 14:00 hour, nn from 1 to 30. The read keeps the 25 with the most CPU (06 to
               30) and folds 01 to 05 into the rest of the kind, which still counts in the total every share is of. */
            await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 95);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 100 + n, t + interval '30 minutes', $1, $2, 'db', '0xC' || lpad(n::text, 2, '0'), '0xC' || n::text, n * 1000000::bigint, n * 1000000::bigint, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN generate_series(1, 30) AS n
WHERE extract(dow FROM t) = 3 AND extract(hour FROM t) = 14",
                BoxId, BoxServer, DarlingMcpTestData.Naive(HeadroomCeilingsReadLiveTests.From), DarlingMcpTestData.Naive(HeadroomCeilingsReadLiveTests.AsOf));
        }, async (postgres, ct) =>
        {
            var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
            var consumers = ceilings.GetProperty("consumers").EnumerateArray().ToList();

            // None clears, so the 10 listed are the 10 with the most CPU, and the other 15 of the 25 ranked are left off.
            Assert.Equal(CeilingsEngine.DefaultConsumersShown, consumers.Count);
            Assert.Equal(Enumerable.Range(21, 10).Reverse().Select(n => (string?)("0xC" + n.ToString("00", CultureInfo.InvariantCulture))), consumers.Select(x => x.GetProperty("key").GetString()));
            Assert.Equal(DarlingHeadroomReaderConsumersPerKind - CeilingsEngine.DefaultConsumersShown, ceilings.GetProperty("consumers_left_off").GetInt32());
            Assert.Contains(CeilingsEngine.LeftOffClause(15), ceilings.GetProperty("sentence").GetString(), StringComparison.Ordinal);
            Assert.Equal(JsonValueKind.Null, ceilings.GetProperty("consumers_note").ValueKind);

            // 0xC30's 90 s over the three hours is 6.45% of every query's 1,395 s, the five past the cap included (6.67% without them).
            Assert.Equal(6.5, consumers[0].GetProperty("share_of_kind_cpu_percent").GetDouble());
        });
    }

    private const int DarlingHeadroomReaderConsumersPerKind = PerformanceMonitor.Darling.Storage.DarlingHeadroomReader.CeilingsConsumersPerKind;

    [Fact]
    public async Task AReachWithGrowth_GivesCeilingsAtTheMultiplierApplied()
    {
        var asOf = HeadroomCeilingsReadLiveTests.AsOf;
        var from = asOf.AddDays(-21);
        var spike = new DateTime(2026, 11, 15, 23, 0, 0, DateTimeKind.Utc);
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            /* Hour h of the day runs 10 + 5h batch requests/sec, 54 minutes at 5 + h% and 6 at 10 + 3h%, so the hourly 95th percentile is
               4 + 0.6 x load and peaks at 79% at 23:00, under the 80% limit at today's queries. One Sunday 23:00 runs 150 requests/sec on the
               same lines (54 minutes at 33%, 6 at 94%), so the server offers up to 150 / 125 = 1.2x. At 1.1x the 22:00 and 23:00 hours
               cross (10.6 + 3.3h), so the crossing is the first 22:00 after as_of, an hour that never crosses at 1x. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t,
       CASE WHEN date_trunc('hour', t) = $5::timestamp THEN CASE WHEN extract(minute FROM t) < 54 THEN 33 ELSE 94 END
            WHEN extract(minute FROM t) < 54 THEN 5 + extract(hour FROM t)::int ELSE 10 + 3 * extract(hour FROM t)::int END, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(asOf), DarlingMcpTestData.Naive(spike));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + ($1::bigint % 10 + 10) % 10, t, $1, $2, 960, 8, 8, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(asOf));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.perfmon_stats
    (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 10 + 3, t + interval '10 minutes', $1, $2, 'SQLServer:SQL Statistics', 'Batch Requests/sec', '',
       CASE WHEN t = $5::timestamp THEN 150 * 60 ELSE (10 + 5 * extract(hour FROM t)::int) * 60 END,
       CASE WHEN t = $5::timestamp THEN 150 * 60 ELSE (10 + 5 * extract(hour FROM t)::int) * 60 END, 60
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(asOf), DarlingMcpTestData.Naive(spike));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 10 + 1, t + interval '30 minutes', $1, $2, 'db', '0xD1', '0xD1', 60000000, 60000000, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
WHERE extract(hour FROM t) IN (22, 23)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(asOf));
        }, async (postgres, ct) =>
        {
            var grown = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 21, queries_multiplier: 1.1, as_of: HeadroomCeilingsReadLiveTests.AsOfText, cancellationToken: ct));
            Assert.False(grown.TryGetProperty("status", out _), grown.ToString());
            var cpu = grown.GetProperty("cpu");
            Assert.True(cpu.GetProperty("multiplier_check").GetProperty("passed").GetBoolean(), cpu.GetProperty("multiplier_check").ToString());
            Assert.Equal(1.1, cpu.GetProperty("queries_multiplier_applied").GetDouble(), 6);
            var headroom = cpu.GetProperty("headroom");
            Assert.Equal("reached_with_growth", headroom.GetProperty("state").GetString());
            Assert.True(headroom.GetProperty("reached_at_multiplier").GetDouble() > 1.0);

            var ceilings = grown.GetProperty("ceilings");
            Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
            Assert.Equal(headroom.GetProperty("reached_at_utc").GetString(), ceilings.GetProperty("crossing_utc").GetString());
            Assert.Equal(new DateTime(2026, 11, 30, 22, 0, 0, DateTimeKind.Utc), Utc(ceilings.GetProperty("crossing_utc").GetString()!));
            Assert.Equal("0xD1", Assert.Single(ceilings.GetProperty("consumers").EnumerateArray()).GetProperty("key").GetString());

            // At today's queries nothing crosses, so the ceilings above are the multiplier's.
            var today = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            Assert.Equal("nothing_to_recommend", today.GetProperty("state").GetString());
        });
    }

    [Fact]
    public async Task AnAsOfRead_TakesAConsumerRowCollectedAtAsOf_AndLeavesOutEveryRowAfterIt()
    {
        /* A Wednesday at 14:40, so the 14:00 crossing hour is the lookback's last hour and every row below is in it. */
        var asOf = new DateTime(2026, 11, 25, 14, 40, 0, DateTimeKind.Utc);
        var seedFrom = new DateTime(2026, 11, 4, 0, 0, 0, DateTimeKind.Utc);
        var seedTo = new DateTime(2026, 11, 26, 0, 0, 0, DateTimeKind.Utc);
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            /* CPU rows run past as_of: 95% at each Wednesday 14:00, 40% elsewhere, 8 CPUs. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t,
       CASE WHEN extract(dow FROM t) = 3 AND extract(hour FROM t) = 14 THEN 95 ELSE 40 END, 10
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(seedFrom), DarlingMcpTestData.Naive(seedTo));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + ($1::bigint % 10 + 10) % 10, t, $1, $2, 960, 8, 8, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(seedFrom), DarlingMcpTestData.Naive(seedTo));

            /* In the crossing hour: 0xE1 before as_of, 0xE2 at as_of, 0xE3 one microsecond after it and 0xE4 ten minutes after it. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT 977000 + v.n, $3::timestamp + v.offset_by, $1, $2, 'db', v.q, v.q, 5000000, 5000000, 10, 600
FROM (VALUES (1, '0xE1', interval '-30 minutes'), (2, '0xE2', interval '0'), (3, '0xE3', interval '1 microsecond'), (4, '0xE4', interval '10 minutes')) AS v(n, q, offset_by)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(asOf));
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 21, as_of: asOf.ToString("o", CultureInfo.InvariantCulture), cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var ceilings = root.GetProperty("ceilings");
            Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
            var keys = ceilings.GetProperty("consumers").EnumerateArray().Select(x => x.GetProperty("key").GetString()).Order(StringComparer.Ordinal).ToList();
            Assert.Equal(new string?[] { "0xE1", "0xE2" }, keys);
            Assert.Equal(0, ceilings.GetProperty("consumers_left_off").GetInt32());
        });
    }

    [Fact]
    public async Task AMidHourAsOf_BoundsTheLastHourAtItsPartInsideTheWindow()
    {
        /* A Wednesday at 14:40, so the lookback's last hour is the 40 minutes [14:00, 14:40] of a crossing hour (#10885). */
        var asOf = new DateTime(2026, 11, 25, 14, 40, 0, DateTimeKind.Utc);
        var seedFrom = new DateTime(2026, 11, 4, 0, 0, 0, DateTimeKind.Utc);
        var seedTo = new DateTime(2026, 11, 26, 0, 0, 0, DateTimeKind.Utc);
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            /* 95% at each Wednesday 14:00, 40% elsewhere, 8 CPUs. The only query CPU is 0xF1's 3,600 s at 14:10 in the last hour. SQL
               Server's CPU time in those 40 minutes is 95% of 8 CPUs, 18,240 s, so removing 0xF1 leaves 95 x 14,640 / 18,240 = 76.3%, under
               the 80% limit, and it clears. A full hour's 27,360 s would leave 95 x 23,760 / 27,360 = 82.5%, which does not. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t,
       CASE WHEN extract(dow FROM t) = 3 AND extract(hour FROM t) = 14 THEN 95 ELSE 40 END, 5
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(seedFrom), DarlingMcpTestData.Naive(seedTo));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + ($1::bigint % 10 + 10) % 10, t, $1, $2, 960, 8, 8, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(seedFrom), DarlingMcpTestData.Naive(seedTo));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES (978001, $3::timestamp - interval '30 minutes', $1, $2, 'db', '0xF1', '0xF1', 3600000000, 3600000000, 10, 600)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(asOf));
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 21, as_of: asOf.ToString("o", CultureInfo.InvariantCulture), cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal(8, root.GetProperty("cpu").GetProperty("today_cpu_count").GetInt32());
            var ceilings = root.GetProperty("ceilings");
            Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
            var query = Assert.Single(ceilings.GetProperty("consumers").EnumerateArray());
            Assert.Equal("0xF1", query.GetProperty("key").GetString());
            Assert.True(query.GetProperty("clears").GetBoolean(), ceilings.ToString());
            Assert.Equal(JsonValueKind.Null, query.GetProperty("crossing_utc").ValueKind);
        });
    }

    [Theory]
    [InlineData(1, 900, 28.6, false)]
    [InlineData(15, 900, 85.7, true)]
    [InlineData(1, null, 85.7, true)]
    public async Task AConsumerRowCollectedJustAfterTheWindowStart_CountsOnlyThePartOfItsIntervalInsideTheWindow(
        int minutesAfterStart, int? intervalSeconds, double sharePercent, bool clears)
    {
        /* A Wednesday at 14:20 with a 20-day lookback, so the lookback starts on Thursday 11-05 at 14:20 and its first hour is the 40
           minutes [14:20, 15:00) of a Thursday 14:00 crossing hour (#10892), enough sampled minutes for the fit to take it. At a whole
           number of weeks the first hour shares the last hour's hour of the week, and the fit takes the two edge halves as one sample at
           the last hour only when both have the sampled minutes a fit hour needs: a 21-day window at 14:20 has a 20-minute last hour,
           which is not a fit hour, so that window folds nothing. */
        var asOf = new DateTime(2026, 11, 25, 14, 20, 0, DateTimeKind.Utc);
        var start = asOf.AddDays(-20);
        var seedFrom = new DateTime(2026, 11, 4, 0, 0, 0, DateTimeKind.Utc);
        var seedTo = new DateTime(2026, 11, 26, 0, 0, 0, DateTimeKind.Utc);
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            /* 95% at each Thursday 14:00, 40% elsewhere, 8 CPUs. The only query CPU is in the first hour: 0xF3's 600 s collected at 14:35
               over 600 s, inside the window, and 0xF2's 3,600 s collected minutesAfterStart after 14:20 over intervalSeconds. SQL Server's
               CPU time in those 40 minutes is 95% of 8 CPUs, 18,240 s. Collected at 14:21 over 900 s, 0xF2's interval starts at 14:06, so 60
               of its 900 s are inside the window and 240 s of CPU counts: 28.6% of the queries' 840 s, and removing it leaves
               95 x 18,000 / 18,240 = 93.8%, over the 80% limit. Counted whole it would be 85.7% of 4,200 s, leaving 95 x 14,640 / 18,240 =
               76.3%, which clears. Collected at 14:35 over 900 s its interval starts at 14:20, inside, and it counts whole. A NULL interval
               counts whole. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t,
       CASE WHEN extract(dow FROM t) = 4 AND extract(hour FROM t) = 14 THEN 95 ELSE 40 END, 5
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(seedFrom), DarlingMcpTestData.Naive(seedTo));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + ($1::bigint % 10 + 10) % 10, t, $1, $2, 960, 8, 8, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(seedFrom), DarlingMcpTestData.Naive(seedTo));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES (979001, $3::timestamp + interval '15 minutes', $1, $2, 'db', '0xF3', '0xF3', 600000000, 600000000, 10, 600),
       (979002, $3::timestamp + make_interval(mins => $4), $1, $2, 'db', '0xF2', '0xF2', 3600000000, 3600000000, 10, $5::integer)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(start), minutesAfterStart, intervalSeconds);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 20, as_of: asOf.ToString("o", CultureInfo.InvariantCulture), cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var ceilings = root.GetProperty("ceilings");
            Assert.True(ceilings.GetProperty("state").GetString() == "ceilings", ceilings.ToString());
            var straddling = Assert.Single(ceilings.GetProperty("consumers").EnumerateArray(), x => x.GetProperty("key").GetString() == "0xF2");
            Assert.True(sharePercent == straddling.GetProperty("share_of_kind_cpu_percent").GetDouble(), ceilings.ToString());
            Assert.True(clears == straddling.GetProperty("clears").GetBoolean(), ceilings.ToString());
        });
    }
}
