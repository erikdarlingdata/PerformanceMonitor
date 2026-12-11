/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11244: the read of <c>get_health_parser_memory_broker</c> over a seeded week, as it was before the count moved into PostgreSQL (every
/// event's XML read and shredded in .NET) and as it is now, alternated in the same run so a busy build machine moves both alike. It prints
/// each round and the median and range of each as <c>KEEP:</c> lines, and asserts no time. It asserts that both reads answer the counts and
/// the rows of shredding every event, so a wrong answer fails the run. It runs only when <c>PM_TIMING_HARNESS</c> is <c>1</c>.
/// <c>PM_BROKER_EVENTS</c> is the broker events (default 300000) and <c>PM_BROKER_ROUNDS</c> the alternating rounds (default 4).
/// Lite's twin is <c>MemoryBrokerWeekTimingTests</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpMemoryBrokerWeekTimingTests
{
    private const string ServerName = "darling-mcp-broker-week-timing";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static int EnvInt(string name, int fallback) =>
        int.TryParse(Environment.GetEnvironmentVariable(name), out var n) && n > 0 ? n : fallback;

    private static void Keep(string line) => Console.WriteLine("KEEP: " + line);

    [Fact]
    public async Task WeekOfBrokerEvents_OldAndNewReadAlternated_11244()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live broker timing.");

        var ct = TestContext.Current.CancellationToken;
        var events = EnvInt("PM_BROKER_EVENTS", 300000);
        var rounds = EnvInt("PM_BROKER_ROUNDS", 4);
        var fixture = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", "real", "memory_broker_ring_buffer_recorded.xml")).Trim();

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};");
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* A SHRINK every 100th, a STABLE every 3rd of the rest, GROW for the others, and an entity in every 997th value so a few events need the full parse. */
            var seed = Stopwatch.StartNew();
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
SELECT $1 + i, now() AT TIME ZONE 'UTC', $2, $3, (now() AT TIME ZONE 'UTC') - make_interval(secs => (i * 160.0 * 3600 / $4)::float8), $5,
       replace(replace($6, '<value>GROW</value>',
           CASE WHEN i % 100 = 0 THEN '<value>SHRINK</value>' WHEN i % 997 = 0 THEN '<value>GR&amp;OW</value>' WHEN i % 3 = 0 THEN '<value>STABLE</value>' ELSE '<value>GROW</value>' END),
           'timestamp=""2026-09-24T16:26:29.279Z""', 'timestamp=""2026-09-24T16:26:' || lpad((i % 60)::text, 2, '0') || '.279Z""')
FROM generate_series(1, $4::int) AS g(i)",
                CollectionIdGenerator.Next() * 1000, ServerId, ServerName, events, SystemHealthParser.MemoryBrokerEvent, fixture);
            await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE system_health_events");
            Keep($"seeded {events} broker events in {seed.ElapsedMilliseconds} ms");

            var end = DateTime.UtcNow;
            var start = end.AddHours(-168);

            /* The read before #11244: every event's XML to .NET, shredded unless it is a plain STABLE or GROW. */
            async Task<(string Counts, string Rows, int Raw, long ReadMs, long ShredMs)> Old()
            {
                var read = Stopwatch.StartNew();
                var xmls = await DarlingSystemHealthReader.ReadEventXmlAsync(postgres, ServerId, start, end, SystemHealthParser.MemoryBrokerEvent, ct);
                var readMs = read.ElapsedMilliseconds;
                var shred = Stopwatch.StartNew();
                var all = new List<MemoryBrokerRecord>();
                foreach (var xml in xmls)
                {
                    var record = SystemHealthSignificance.ShredBrokerForCounting(xml, SystemHealthParser.ParseMemoryBroker);
                    if (record != null) all.Add(record);
                }

                var counts = SystemHealthSignificance.CountBrokerNotifications(all);
                return (Describe(counts), DescribeRows(all.Where(SystemHealthSignificance.IsSignificant)), xmls.Count, readMs, shred.ElapsedMilliseconds);
            }

            async Task<(string Counts, string Rows, int Raw, long ReadMs, long ShredMs)> New()
            {
                var read = Stopwatch.StartNew();
                var (stored, xmls) = await DarlingSystemHealthReader.ReadBrokerEventsForCountingAsync(postgres, ServerId, start, end, ct);
                var readMs = read.ElapsedMilliseconds;
                var shred = Stopwatch.StartNew();
                var all = new List<MemoryBrokerRecord>();
                foreach (var xml in xmls)
                {
                    var record = SystemHealthSignificance.ShredBrokerForCounting(xml, SystemHealthParser.ParseMemoryBroker);
                    if (record != null) all.Add(record);
                }

                var counts = SystemHealthSignificance.CountBrokerNotifications(all);
                var raw = xmls.Count;
                foreach (var (notification, n) in stored)
                {
                    SystemHealthSignificance.AddBrokerNotificationCount(counts, notification, n);
                    raw += n;
                }

                return (Describe(counts), DescribeRows(all.Where(SystemHealthSignificance.IsSignificant)), raw, readMs, shred.ElapsedMilliseconds);
            }

            /* The tool end to end: the first call, then a repeat. */
            var first = Stopwatch.StartNew();
            var firstReply = await DarlingMcpHealthParserTools.GetMemoryBroker(postgres, ServerName, hours_back: 168, limit: 500, cancellationToken: ct);
            Keep($"tool first call {first.ElapsedMilliseconds} ms");
            var repeat = Stopwatch.StartNew();
            await DarlingMcpHealthParserTools.GetMemoryBroker(postgres, ServerName, hours_back: 168, limit: 500, cancellationToken: ct);
            Keep($"tool repeat call {repeat.ElapsedMilliseconds} ms");
            var toolEvents = JsonDocument.Parse(firstReply).RootElement.GetProperty("events_in_window").GetInt32();
            Assert.Equal(events, toolEvents);

            var oldRead = new List<long>();
            var newRead = new List<long>();
            for (var round = 1; round <= rounds; round++)
            {
                var sw = Stopwatch.StartNew();
                var o = await Old();
                var oldMs = sw.ElapsedMilliseconds;
                sw.Restart();
                var n = await New();
                var newMs = sw.ElapsedMilliseconds;
                Assert.Equal(o.Raw, n.Raw);
                Assert.Equal(events, n.Raw);
                Assert.Equal(o.Counts, n.Counts);
                Assert.Equal(o.Rows, n.Rows);
                oldRead.Add(oldMs);
                newRead.Add(newMs);
                Keep($"round {round}: old {oldMs} ms (store read {o.ReadMs}, shred {o.ShredMs}), new {newMs} ms (store read {n.ReadMs}, shred {n.ShredMs})");
            }

            Keep($"old read median {Median(oldRead)} ms, range {oldRead.Min()} to {oldRead.Max()} ms over {rounds} rounds");
            Keep($"new read median {Median(newRead)} ms, range {newRead.Min()} to {newRead.Max()} ms over {rounds} rounds");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DarlingMcpTestData.ExecAsync(cleanup, cleanupCt, $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};"));
        }
    }

    private static long Median(List<long> values)
    {
        var sorted = values.OrderBy(v => v).ToList();
        return sorted[sorted.Count / 2];
    }

    private static string Describe(IEnumerable<KeyValuePair<string, int>> counts) =>
        string.Join(",", counts.Select(kv => kv.Key + "=" + kv.Value.ToString(CultureInfo.InvariantCulture)));

    private static string DescribeRows(IEnumerable<MemoryBrokerRecord> rows) =>
        string.Join(";", rows.Select(r => r.EventTime?.ToString("o") + "|" + r.Notification));
}
