/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11244: <c>get_health_parser_memory_broker</c> at 168 hours was slow on a busy server with a week of broker events at about one per second.
/// This seeds a week of that size (about 580,000 broker events, a SHRINK among about a hundred, the XML in the shape SQL Server
/// writes, with a few events that only a full parse can read, and other event types beside them), times the tool's first call and a
/// repeat, then alternates the read as it was before the count moved into the store with the read now, so a busy build machine
/// moves both alike. It prints the phases of each and the statement apart from its transfer. It asserts no time. It asserts that every
/// round answers with the counts and the rows of shredding every event, so a wrong answer fails the run. It runs only when
/// <c>PM_TIMING_HARNESS</c> is <c>1</c>. <c>PM_BROKER_EVENTS</c> is the broker events (default 580000), <c>PM_BROKER_ROUNDS</c> the
/// alternating rounds (default 4) and <c>PM_TIMING_OUT</c> a file the report is also written to.
/// </summary>
[Collection("timing")]
public sealed class MemoryBrokerWeekTimingTests : IDisposable
{
    private const string ServerName = "BrokerWeekSrv";
    private const int HoursBack = 168;

    private readonly ITestOutputHelper _output;
    private readonly string _tempDir;
    private readonly string _configDir;
    private DuckDbInitializer? _duckDb;

    public MemoryBrokerWeekTimingTests(ITestOutputHelper output)
    {
        _output = output;
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(_configDir);
    }

    public void Dispose()
    {
        _duckDb?.Dispose();
        try
        {
            if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static int EnvInt(string name, int fallback) =>
        int.TryParse(Environment.GetEnvironmentVariable(name), out var n) && n > 0 ? n : fallback;

    private static string Ms(TimeSpan t) => ((long)t.TotalMilliseconds).ToString(CultureInfo.InvariantCulture);

    private async Task ExecuteAsync(string sql, params object[] values)
    {
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values)
            cmd.Parameters.Add(new DuckDBParameter { Value = v });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>
    /// The week: one broker event about every second, each XML in the shape the ring buffer writes (a data element per column with its
    /// type element, on one line, 13 of them and then the empty self-closing call_stack element SQL Server writes). A GROW every third event and a SHRINK every <c>PM_BROKER_SHRINK_EVERY</c>th (default 5, the share the field's busiest server showed), the rest STABLE. One event in 5000 writes its
    /// notification with a character reference, which only a full parse reads. Other event types (wait_info) fill about a third of the table.
    /// </summary>
    private async Task SeedAsync(int serverId, int brokerEvents)
    {
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();

        var weekMicros = (HoursBack - 1) * 3600L * 1_000_000L;
        await ExecuteAsync(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
SELECT i, now()::TIMESTAMP, $1, 'BrokerWeekSrv', ts, $2,
       '<event name=""memory_broker_ring_buffer_recorded"" package=""sqlserver"" timestamp=""' || strftime(ts, '%Y-%m-%dT%H:%M:%S') || '.000Z"">'
       || '<data name=""id""><type name=""uint32"" package=""package0""/><value>' || i || '</value></data>'
       || '<data name=""pool_metadata_id""><type name=""int32"" package=""package0""/><value>' || (i % 4) || '</value></data>'
       || '<data name=""delta_time""><type name=""int64"" package=""package0""/><value>' || (30000 + i % 700) || '</value></data>'
       || '<data name=""memory_ratio""><type name=""int32"" package=""package0""/><value>' || (50 + i % 90) || '</value></data>'
       || '<data name=""new_target""><type name=""int64"" package=""package0""/><value>' || (1048576 + i % 5000) || '</value></data>'
       || '<data name=""overall""><type name=""int64"" package=""package0""/><value>' || (2097152 + i % 9000) || '</value></data>'
       || '<data name=""rate""><type name=""int64"" package=""package0""/><value>' || (512 + i % 40) || '</value></data>'
       || '<data name=""currently_predicated""><type name=""int64"" package=""package0""/><value>' || (900000 + i % 7000) || '</value></data>'
       || '<data name=""currently_allocated""><type name=""int64"" package=""package0""/><value>' || (1000000 + i % 8000) || '</value></data>'
       || '<data name=""previously_allocated""><type name=""int64"" package=""package0""/><value>' || (1100000 + i % 6000) || '</value></data>'
       || '<data name=""delta_memory""><type name=""int64"" package=""package0""/><value>' || (4096 + i % 300) || '</value></data>'
       || '<data name=""broker""><type name=""unicode_string"" package=""package0""/><value>' || list_extract(['MEMORYBROKER_FOR_CACHE', 'MEMORYBROKER_FOR_STEAL', 'MEMORYBROKER_FOR_RESERVE', 'MEMORYBROKER_FOR_HASHED_STATS', 'MEMORYBROKER_FOR_COMMITTED'], (i % 5) + 1) || '</value></data>'
       || '<data name=""notification""><type name=""unicode_string"" package=""package0""/><value>'
       || CASE WHEN i % $6 = 0 THEN 'SHRINK' WHEN i % 5000 = 7 THEN '&#71;ROW' WHEN i % 3 = 0 THEN 'GROW' ELSE 'STABLE' END
       || '</value></data><data name=""call_stack""><value/></data></event>'
FROM (SELECT i, $5::TIMESTAMP - to_microseconds(((i * $4) // $3)::BIGINT) - INTERVAL 5 MINUTE AS ts FROM range(1, $3 + 1) AS t(i))",
            serverId, SystemHealthParser.MemoryBrokerEvent, brokerEvents, weekMicros, DateTime.UtcNow, (long)EnvInt("PM_BROKER_SHRINK_EVERY", 5));

        var waitInfo = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", "wait_info.xml"));
        await ExecuteAsync(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
SELECT 100000000 + i, now()::TIMESTAMP, $1, 'BrokerWeekSrv',
       $6::TIMESTAMP - to_microseconds(((i * $4) // $3)::BIGINT) - INTERVAL 7 MINUTE,
       $2, $5 || '<!-- ' || i::VARCHAR || ' -->'
FROM range(1, $3 + 1) AS t(i)",
            serverId, SystemHealthParser.WaitInfoEvent, brokerEvents / 3, weekMicros, waitInfo, DateTime.UtcNow);
    }

    /// <summary>The read as it was before the count moved into the store (the merge commit of #11259): every broker event's XML into
    /// .NET, a stub for each event that cannot be a SHRINK, a shred for the rest.</summary>
    private async Task<(List<MemoryBrokerRecord> Significant, SortedDictionary<string, int> Counts, int Raw, TimeSpan Read, TimeSpan Count)> OldReadAsync(
        int serverId, DateTime start, DateTime end)
    {
        var read = Stopwatch.StartNew();
        var xmls = new List<string>();
        using (var readLock = _duckDb!.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
SELECT
    event_xml
FROM " + StoredEventCopies.SystemHealthEvents("server_id = $1 AND event_time > $2 AND event_time <= $3 AND event_type = $4 AND event_xml IS NOT NULL") + @" AS ev
ORDER BY event_time DESC";
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = start });
            cmd.Parameters.Add(new DuckDBParameter { Value = end });
            cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.MemoryBrokerEvent });
            using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
            while (await reader.ReadAsync(TestContext.Current.CancellationToken))
                xmls.Add(reader.GetString(0));
        }

        var readTime = read.Elapsed;
        var count = Stopwatch.StartNew();
        var records = new List<MemoryBrokerRecord>();
        foreach (var xml in xmls)
        {
            if (SystemHealthSignificance.ShredBrokerForCounting(xml) is { } record)
                records.Add(record);
        }

        var significant = records.Where(SystemHealthSignificance.IsSignificant).ToList();
        return (significant, SystemHealthSignificance.CountBrokerNotifications(records), xmls.Count, readTime, count.Elapsed);
    }

    /// <summary>The statement as it was before the materialized CTE kept the XML only of the events read back (the CTE selected every event's
    /// XML), run and folded the way <c>GetMemoryBrokerWithCountsAsync</c> does, so the store-read phase and the whole call can be compared with it.</summary>
    private async Task<(int Raw, SortedDictionary<string, int> Counts, List<(DateTime? EventTime, long? BrokerId, string? Notification)> Significant, TimeSpan Read)> CteBeforeReadAsync(
        int serverId, DateTime start, DateTime end)
    {
        var timer = Stopwatch.StartNew();
        var counted = new List<(string Notification, int Events)>();
        var xmls = new List<string>();
        using (var readLock = _duckDb!.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var cmd = connection.CreateCommand();
            var events = StoredEventCopies.SystemHealthEvents("server_id = $1 AND event_time > $2 AND event_time <= $3 AND event_type = $4 AND event_xml IS NOT NULL");
            cmd.CommandText = $@"
WITH c AS MATERIALIZED
(
    SELECT
        ev.event_time,
        CASE WHEN contains(ev.event_xml, '<data name=""notification"">') AND regexp_full_match(ev.event_xml, $5)
             THEN regexp_extract(ev.event_xml, $6, 1) END AS n,
        ev.event_xml
    FROM {events} AS ev
)
SELECT n, COUNT(*) AS events, NULL AS event_xml, NULL AS event_time
FROM c
WHERE n IS NOT NULL
AND   n <> 'SHRINK'
GROUP BY n
UNION ALL
SELECT NULL, NULL, event_xml, event_time
FROM c
WHERE n IS NULL
OR    n = 'SHRINK'
ORDER BY event_time DESC NULLS LAST";
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = start });
            cmd.Parameters.Add(new DuckDBParameter { Value = end });
            cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.MemoryBrokerEvent });
            cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthSignificance.PlainBrokerEventPattern });
            cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthSignificance.PlainBrokerNotificationPattern });
            using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
            while (await reader.ReadAsync(TestContext.Current.CancellationToken))
            {
                if (reader.IsDBNull(2))
                    counted.Add((reader.GetString(0), (int)reader.GetInt64(1)));
                else
                    xmls.Add(reader.GetString(2));
            }
        }

        var read = timer.Elapsed;
        var records = new List<MemoryBrokerRecord>();
        foreach (var xml in xmls)
        {
            if (SystemHealthSignificance.ShredBrokerForCounting(xml, SystemHealthParser.ParseMemoryBroker) is { } record)
                records.Add(record);
        }

        var counts = SystemHealthSignificance.CountBrokerNotifications(records);
        var raw = xmls.Count;
        foreach (var (notification, events) in counted)
        {
            SystemHealthSignificance.AddBrokerNotificationCount(counts, notification, events);
            raw += events;
        }

        return (raw, counts, records.Where(SystemHealthSignificance.IsSignificant).Select(r => (r.EventTime, r.BrokerId, r.Notification)).ToList(), read);
    }

    /// <summary>The milliseconds a phase took, from the phase line the slow-read message carries.</summary>
    private static long PhaseMs(ReadPhaseSplit phases, string phase)
    {
        var m = System.Text.RegularExpressions.Regex.Match(phases.Describe(phases.Total), phase + @" (\d+) ms");
        return m.Success ? long.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture) : -1;
    }

    /// <summary>One statement run to completion, three times, so a build machine's spread shows: the store's own time with and without
    /// the event copies rule, and with and without the XML text crossing into .NET.</summary>
    private async Task TimeStatementAsync(StringBuilder report, string label, string sql, int serverId, DateTime start, DateTime end, bool readRows)
    {
        var runs = new List<long>();
        long rows = 0;
        for (var rep = 0; rep < 3; rep++)
        {
            var timer = Stopwatch.StartNew();
            using var readLock = _duckDb!.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = start });
            cmd.Parameters.Add(new DuckDBParameter { Value = end });
            cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.MemoryBrokerEvent });
            using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
            rows = 0;
            while (await reader.ReadAsync(TestContext.Current.CancellationToken))
            {
                rows++;
                if (readRows) _ = reader.GetString(0);
            }

            runs.Add(timer.ElapsedMilliseconds);
        }

        report.AppendLine($"statement {label}: {string.Join(" / ", runs)} ms, {rows} rows");
    }

    [Fact]
    public async Task WeekOfBrokerEvents_ToolAndReadPhasesAtFieldSize()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");

        var report = new StringBuilder();
        try
        {
        var serverManager = new ServerManager(_configDir);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        serverManager.AddServer(server);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

        var brokerEvents = EnvInt("PM_BROKER_EVENTS", 580_000);
        var seedStarted = Stopwatch.GetTimestamp();
        await SeedAsync(serverId, brokerEvents);
        report.AppendLine($"seed took {(long)Stopwatch.GetElapsedTime(seedStarted).TotalSeconds} s, {brokerEvents} broker events");

        var service = new LocalDataService(_duckDb!);

        /* The tool at 168 hours, first call and repeat. */
        var toolAnswers = new List<string>();
        var slowThreshold = ReadLockWaitTally.SlowReadThreshold;
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.Zero;
        AppLogger.DrainBufferedLines();
        foreach (var call in new[] { "first", "repeat" })
        {
            var started = Stopwatch.GetTimestamp();
            var json = await McpHealthParserTools.GetMemoryBroker(service, serverManager, ServerName, HoursBack);
            report.AppendLine($"KEEP: tool {call}: {(long)Stopwatch.GetElapsedTime(started).TotalMilliseconds} ms, {json.Length} chars, events_in_window {Between(json, "\"events_in_window\":", ",")}, event_count {Between(json, "\"event_count\":", ",")}");
            toolAnswers.Add(json);
            foreach (var line in AppLogger.DrainBufferedLines().Where(l => l.Contains("Memory broker read took", StringComparison.Ordinal)))
                report.AppendLine("KEEP: log: " + line);
        }

        ReadLockWaitTally.SlowReadThreshold = slowThreshold;

        /* The statement apart from what is done with it. */
        {
            var end = DateTime.UtcNow;
            var start = end.AddHours(-HoursBack);
            var where = "server_id = $1 AND event_time > $2 AND event_time <= $3 AND event_type = $4 AND event_xml IS NOT NULL";
            await TimeStatementAsync(report, "plain view, XML read", $"SELECT event_xml FROM v_system_health_events WHERE {where} ORDER BY event_time DESC", serverId, start, end, readRows: true);
            await TimeStatementAsync(report, "plain view, XML not read", $"SELECT length(event_xml) FROM v_system_health_events WHERE {where} ORDER BY event_time DESC", serverId, start, end, readRows: false);
            await TimeStatementAsync(report, "copies rule, XML read", $"SELECT event_xml FROM {StoredEventCopies.SystemHealthEvents(where)} AS ev ORDER BY event_time DESC", serverId, start, end, readRows: true);
            await TimeStatementAsync(report, "copies rule, XML not read", $"SELECT length(event_xml) FROM {StoredEventCopies.SystemHealthEvents(where)} AS ev ORDER BY event_time DESC", serverId, start, end, readRows: false);
        }

        {
            var end = DateTime.UtcNow;
            var start = end.AddHours(-HoursBack);
            var where = "server_id = $1 AND event_time > $2 AND event_time <= $3 AND event_type = $4 AND event_xml IS NOT NULL";
            await TimeStatementAsync(report, "plain view count rows", $"SELECT 1 FROM v_system_health_events WHERE {where}", serverId, start, end, readRows: false);
            await TimeStatementAsync(report, "copies rule count rows", $"SELECT 1 FROM {StoredEventCopies.SystemHealthEvents(where)} AS ev", serverId, start, end, readRows: false);
        }

        /* Alternating rounds: the read before, then the read now, so one busy build machine moves both alike. */
        var reference = await ReferenceAsync(serverId);
        var rounds = EnvInt("PM_BROKER_ROUNDS", 4);
        var oldTotals = new List<long>();
        var newTotals = new List<long>();
        var cteBeforeTotals = new List<long>();
        var cteBeforeReads = new List<long>();
        var newReads = new List<long>();
        for (var round = 1; round <= rounds; round++)
        {
            var end = DateTime.UtcNow;
            var start = end.AddHours(-HoursBack);

            var timer = Stopwatch.StartNew();
            var old = await OldReadAsync(serverId, start, end);
            oldTotals.Add(timer.ElapsedMilliseconds);
            report.AppendLine($"round {round} before: {timer.ElapsedMilliseconds} ms (store read {Ms(old.Read)} ms, count and shred {Ms(old.Count)} ms)");
            AssertSame("before", reference, (old.Significant.Select(r => (r.EventTime, r.BrokerId, r.Notification)).ToList(), old.Counts, old.Raw));

            /* The statement whose CTE kept every event's XML, then the one that keeps only what is read back. */
            timer.Restart();
            var cteBefore = await CteBeforeReadAsync(serverId, start, end);
            cteBeforeTotals.Add(timer.ElapsedMilliseconds);
            cteBeforeReads.Add((long)cteBefore.Read.TotalMilliseconds);
            report.AppendLine($"round {round} CTE keeps every XML: {timer.ElapsedMilliseconds} ms (store read {Ms(cteBefore.Read)} ms)");
            AssertSame("CTE keeps every XML", reference, (cteBefore.Significant, cteBefore.Counts, cteBefore.Raw));

            var phases = new ReadPhaseSplit();
            timer.Restart();
            var (rows, significantCount, counts, raw) = await service.GetMemoryBrokerWithCountsAsync(serverId, HoursBack, asOfUtc: end, phases: phases, limit: 50);
            Assert.Equal(reference.Significant.Count, significantCount);
            newTotals.Add(timer.ElapsedMilliseconds);
            newReads.Add(PhaseMs(phases, "store read"));
            report.AppendLine($"round {round} now: {timer.ElapsedMilliseconds} ms, {phases.Describe(phases.Total)}");
            AssertSame("now", (reference.Significant.Take(50).ToList(), reference.Counts, reference.Raw), (rows.Select(r => (r.EventTime, r.BrokerId, r.Notification)).ToList(), counts, raw));
        }

        /* The tool again, after the rounds: the first two calls above ran on a store just seeded. */
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.Zero;
        AppLogger.DrainBufferedLines();
        foreach (var call in new[] { "third", "fourth" })
        {
            var started = Stopwatch.GetTimestamp();
            await McpHealthParserTools.GetMemoryBroker(service, serverManager, ServerName, HoursBack);
            report.AppendLine($"KEEP: tool {call}: {(long)Stopwatch.GetElapsedTime(started).TotalMilliseconds} ms");
            foreach (var line in AppLogger.DrainBufferedLines().Where(l => l.Contains("Memory broker read took", StringComparison.Ordinal)))
                report.AppendLine("KEEP: log: " + line);
        }

        ReadLockWaitTally.SlowReadThreshold = slowThreshold;

        /* The events the store hands back as XML for the window, which is what the plain-event pattern decides: every event when it matches none. */
        {
            var end = DateTime.UtcNow;
            var (counted, xmls) = await service.ReadBrokerEventsForCountingAsync(serverId, end.AddHours(-HoursBack), end, limit: 50);
            report.AppendLine($"KEEP: store hands back {xmls.Count} XML rows and counts {counted.Sum(c => c.Events)} events ({string.Join(", ", counted.OrderBy(c => c.Notification).Select(c => c.Notification + " " + c.Events))})");
        }

        report.AppendLine($"before: median {Median(oldTotals)} ms, range {oldTotals.Min()} to {oldTotals.Max()} ms");
        report.AppendLine($"now: median {Median(newTotals)} ms, range {newTotals.Min()} to {newTotals.Max()} ms");
        report.AppendLine($"KEEP: rounds {rounds}, {brokerEvents} broker events, {HoursBack} hours");
        report.AppendLine($"KEEP: CTE keeps every XML, store read median {Median(cteBeforeReads)} ms range {cteBeforeReads.Min()} to {cteBeforeReads.Max()}, whole call median {Median(cteBeforeTotals)} ms range {cteBeforeTotals.Min()} to {cteBeforeTotals.Max()}");
        report.AppendLine($"KEEP: CTE keeps needed XML, store read median {Median(newReads)} ms range {newReads.Min()} to {newReads.Max()}, whole call median {Median(newTotals)} ms range {newTotals.Min()} to {newTotals.Max()}");
        report.AppendLine($"KEEP: before the count moved into the store, whole call median {Median(oldTotals)} ms range {oldTotals.Min()} to {oldTotals.Max()}");

        /* Every tool call answered with the rows and the counts the reference has, so a fast wrong answer fails here. */
        foreach (var json in toolAnswers)
        {
            Assert.Equal(reference.Raw.ToString(CultureInfo.InvariantCulture), Between(json, "\"events_in_window\":", ","));
            Assert.Equal(reference.Significant.Count.ToString(CultureInfo.InvariantCulture), Between(json, "\"event_count\":", ","));
        }
        }
        finally
        {
            foreach (var line in report.ToString().Split('\n', StringSplitOptions.RemoveEmptyEntries))
                _output.WriteLine(line.TrimEnd());
            if (Environment.GetEnvironmentVariable("PM_TIMING_OUT") is { Length: > 0 } outFile)
                File.WriteAllText(outFile, report.ToString());
        }
    }

    private static long Median(List<long> values)
    {
        var sorted = values.OrderBy(v => v).ToList();
        return sorted[sorted.Count / 2];
    }

    private static string Between(string text, string after, string until)
    {
        var i = text.IndexOf(after, StringComparison.Ordinal);
        if (i < 0) return "?";
        i += after.Length;
        var j = text.IndexOf(until, i, StringComparison.Ordinal);
        return j < 0 ? text[i..] : text[i..j];
    }

    private static void AssertSame(string label,
        (List<(DateTime? EventTime, long? BrokerId, string? Notification)> Significant, SortedDictionary<string, int> Counts, int Raw) reference,
        (List<(DateTime? EventTime, long? BrokerId, string? Notification)> Significant, SortedDictionary<string, int> Counts, int Raw) actual)
    {
        Assert.True(reference.Raw == actual.Raw, $"{label}: raw {actual.Raw}, reference {reference.Raw}");
        Assert.Equal(reference.Counts.ToDictionary(kv => kv.Key, kv => kv.Value), actual.Counts.ToDictionary(kv => kv.Key, kv => kv.Value));
        Assert.Equal(reference.Significant, actual.Significant);
    }

    /// <summary>What shredding every event answers, straight from the table.</summary>
    private async Task<(List<(DateTime? EventTime, long? BrokerId, string? Notification)> Significant, SortedDictionary<string, int> Counts, int Raw)> ReferenceAsync(int serverId)
    {
        var xmls = new List<string>();
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT event_xml FROM system_health_events WHERE server_id = $1 AND event_type = $2 ORDER BY event_time DESC";
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.MemoryBrokerEvent });
        using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
            xmls.Add(reader.GetString(0));

        var records = xmls.Select(SystemHealthParser.ParseMemoryBroker).Where(r => r != null).Select(r => r!).ToList();
        return (records.Where(SystemHealthSignificance.IsSignificant).Select(r => (r.EventTime, r.BrokerId, r.Notification)).ToList(),
            SystemHealthSignificance.CountBrokerNotifications(records), xmls.Count);
    }
}
