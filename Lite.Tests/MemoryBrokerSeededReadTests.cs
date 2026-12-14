/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #11244: get_health_parser_memory_broker over a week of mixed system_health rows. A week of the broker ring buffer holds
/// many STABLE and GROW events for each SHRINK, and the read has to report all of them by notification value.
/// </summary>
public sealed class MemoryBrokerSeededReadTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = 4242;

    private readonly DuckDbInitializer _duckDb;

    public MemoryBrokerSeededReadTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    private static string LoadFixture(string name) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", name));

    /// <summary>The broker fixture in the one-line shape SQL Server writes, which is what the plain-event path reads.</summary>
    private static string OneLine(string xml) => Regex.Replace(xml.Trim(), @">\s+<", "><");

    /// <summary>
    /// Seeds <paramref name="brokerEvents"/> broker events over the last week (a SHRINK every <paramref name="shrinkEvery"/>th, GROW and STABLE
    /// for the rest) and <paramref name="otherEvents"/> events of other kinds, all with distinct XML.
    /// </summary>
    private async Task SeedWeekAsync(int brokerEvents, int shrinkEvery, int otherEvents, string? brokerXml = null)
    {
        var broker = brokerXml ?? LoadFixture("memory_broker.xml");
        var waitInfo = LoadFixture("wait_info.xml");
        var error = LoadFixture("error_reported.xml");

        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();

        async Task Insert(string sql, params object[] values)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            foreach (var v in values)
                cmd.Parameters.Add(new DuckDBParameter { Value = v });
            await cmd.ExecuteNonQueryAsync();
        }

        var weekSeconds = 7 * 24 * 3600 - 3600;
        await Insert(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
SELECT i, now()::TIMESTAMP, $1, 'TestSrv',
       ($7::TIMESTAMP - to_seconds(((i * $5) // $4)::BIGINT)),
       $2,
       replace(replace($3, '<value>1</value>', '<value>' || i::VARCHAR || '</value>'), '>STABLE<',
               CASE WHEN i % $6 = 0 THEN '>SHRINK<' WHEN i % 3 = 0 THEN '>GROW<' ELSE '>STABLE<' END)
FROM range(1, $4 + 1) AS t(i)",
            ServerId, SystemHealthParser.MemoryBrokerEvent, broker, brokerEvents, weekSeconds, shrinkEvery, DateTime.UtcNow);

        await Insert(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
SELECT 10000000 + i, now()::TIMESTAMP, $1, 'TestSrv',
       ($8::TIMESTAMP - to_seconds(((i * $5) // $4)::BIGINT)),
       CASE WHEN i % 2 = 0 THEN $2 ELSE $3 END,
       CASE WHEN i % 2 = 0 THEN $6 ELSE $7 END || '<!-- ' || i::VARCHAR || ' -->'
FROM range(1, $4 + 1) AS t(i)",
            ServerId, SystemHealthParser.WaitInfoEvent, SystemHealthParser.ErrorReportedEvent, otherEvents, weekSeconds, waitInfo, error, DateTime.UtcNow);
    }

    /// <summary>What the read answered before #11244: shred every event, count them all, keep the SHRINK ones.</summary>
    private async Task<(List<MemoryBrokerRecord> Significant, SortedDictionary<string, int> Counts, int Raw)> ShredEveryEventAsync()
    {
        var xmls = new List<string>();
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT event_xml FROM system_health_events WHERE event_type = $1 ORDER BY event_time DESC";
        cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.MemoryBrokerEvent });
        using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            xmls.Add(reader.GetString(0));

        var records = xmls.Select(SystemHealthParser.ParseMemoryBroker).Where(r => r != null).Select(r => r!).ToList();
        return (records.Where(SystemHealthSignificance.IsSignificant).ToList(), SystemHealthSignificance.CountBrokerNotifications(records), xmls.Count);
    }

    /// <summary>
    /// #11244: a week of mixed system_health rows with a few SHRINK among many STABLE and GROW broker events. The read answers the rows and
    /// the counts that shredding every event answers, and it shreds only the events that can be shown.
    /// </summary>
    [Fact]
    public async Task WeekOfMixedEvents_AnswersWhatShreddingEveryEventAnswers_ShreddingOnlyTheShrinks_11244()
    {
        await SeedWeekAsync(brokerEvents: 3000, shrinkEvery: 100, otherEvents: 3000, brokerXml: OneLine(LoadFixture("memory_broker.xml")));
        var reference = await ShredEveryEventAsync();
        Assert.Equal(30, reference.Significant.Count);

        var service = new LocalDataService(_duckDb);
        var shredded = 0;
        var (rows, _, counts, raw) = await service.GetMemoryBrokerWithCountsAsync(ServerId, 168, shred: xml =>
        {
            shredded++;
            return SystemHealthParser.ParseMemoryBroker(xml);
        });

        Assert.Equal(reference.Raw, raw);
        Assert.Equal(reference.Counts.ToDictionary(kv => kv.Key, kv => kv.Value), counts.ToDictionary(kv => kv.Key, kv => kv.Value));
        Assert.Equal(reference.Significant.Select(r => (r.EventTime, r.BrokerId, r.Notification)), rows.Select(r => (r.EventTime, r.BrokerId, r.Notification)));

        /* Only the 30 SHRINK events are shredded: the 2970 STABLE and GROW events are counted from their notification. */
        Assert.Equal(30, shredded);
    }

    /// <summary>
    /// #11244: the same answer whether or not an event is shredded. An event in the plain broker shape (it starts with the event element,
    /// holds flat ASCII data elements, and allows whitespace between elements and after the end tag) is counted from its stub without a
    /// shred, unless its notification is SHRINK. Every other event is shredded: a SHRINK, one with a leading blank, an entity reference, a
    /// CDATA section or non-ASCII text, one with no notification, and one that does not shred at all.
    /// </summary>
    [Fact]
    public async Task OddBrokerEvents_AnswerWhatShreddingEveryEventAnswers_11244()
    {
        var oneLine = OneLine(LoadFixture("memory_broker.xml"));
        var odd = new List<string>
        {
            LoadFixture("memory_broker.xml"),
            oneLine,
            oneLine.Replace(">STABLE<", ">SHRINK<", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", ">GROW<", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", ">SHRINK <", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", ">&#83;HRINK<", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", "><![CDATA[SHRINK]]><", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", ">SH<!-- c -->RINK<", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", ">STABL&#69;<", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", "><", StringComparison.Ordinal),
            oneLine.Replace("<value>STABLE</value>", "<value/>", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", ">STABLE\r\nGROW<", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", ">STABLEé<", StringComparison.Ordinal),
            oneLine.Replace("<data name=\"notification\"><value>STABLE</value></data>", "", StringComparison.Ordinal),
            oneLine.Replace("<data name=\"broker\">", "<data name=\"notification\"><value>GROW</value></data><data name=\"broker\">", StringComparison.Ordinal),
            oneLine.Replace("</event>", "", StringComparison.Ordinal),
            oneLine.Replace("</event>", "<data name=\"notification\"><value>SHRINK</value></data></event>", StringComparison.Ordinal),
            "  " + oneLine,
            oneLine + "\n",
            "<?xml version=\"1.0\"?>" + oneLine,
            "<events>" + oneLine + "</events>",
            "not xml",
            /* #11244: the shape SQL Server writes, with a type element on each value, and with a text element after one. */
            oneLine.Replace("<value>", "<type name=\"unicode_string\" package=\"package0\"/><value>", StringComparison.Ordinal),
            oneLine.Replace("<value>STABLE</value>", "<value>GROW</value><text>GROW</text>", StringComparison.Ordinal),
            oneLine.Replace("<value>STABLE</value>", "<value>SHRINK</value><text>x</text>", StringComparison.Ordinal),
            /* #11244: an empty text element, and the empty self-closing call_stack data element SQL Server writes at the end of the event. */
            oneLine.Replace("<value>STABLE</value>", "<value>GROW</value><text/>", StringComparison.Ordinal),
            RealShape("GROW"),
            RealShape("SHRINK"),
            /* #11452: the first notification node holds the empty self-closing value and a second notification node follows it. The event's
               notification is the first node's, which has no value, so it counts under no notification, and the second node's GROW or SHRINK is
               not read in its place. */
            oneLine.Replace("<data name=\"notification\"><value>STABLE</value></data>", "<data name=\"notification\"><value/></data><data name=\"notification\"><value>GROW</value></data>", StringComparison.Ordinal),
            oneLine.Replace("<data name=\"notification\"><value>STABLE</value></data>", "<data name=\"notification\"><value/></data><data name=\"notification\"><value>SHRINK</value></data>", StringComparison.Ordinal),
        };

        var now = DateTime.UtcNow;
        await StoreThroughTheCollectorAsync(odd.Select((xml, i) => (xml, now.AddMinutes(-(i + 1)))).ToList(), now);

        var reference = await ShredEveryEventAsync();
        var service = new LocalDataService(_duckDb);

        /* #11244: the answer is the one shredding every event gives with the store's column as the collector wrote it, with the column NULL on
           every row (a store written by a build that did not keep it, or an archive file from before the column), and with the column NULL on
           every other row (a store the upgrade left half-filled). A collector value that disagrees with the fallback for any shape fails the first. */
        Assert.Equal(0, await CountRowsAsync("plain_notification IS NULL"));
        await AssertTheReadAnswersTheShredAsync(service, reference);

        await ExecuteAsync("UPDATE system_health_events SET plain_notification = NULL WHERE (epoch(event_time)::BIGINT // 60) % 2 = 0");
        Assert.True(await CountRowsAsync("plain_notification IS NULL") > 0);
        Assert.True(await CountRowsAsync("plain_notification IS NOT NULL") > 0);
        await AssertTheReadAnswersTheShredAsync(service, reference);

        await ExecuteAsync("UPDATE system_health_events SET plain_notification = NULL");
        Assert.Equal(odd.Count, await CountRowsAsync("plain_notification IS NULL"));
        await AssertTheReadAnswersTheShredAsync(service, reference);
    }

    private static async Task AssertTheReadAnswersTheShredAsync(
        LocalDataService service, (List<MemoryBrokerRecord> Significant, SortedDictionary<string, int> Counts, int Raw) reference)
    {
        var (rows, significant, counts, raw) = await service.GetMemoryBrokerWithCountsAsync(ServerId, 24);

        Assert.Equal(reference.Raw, raw);
        Assert.Equal(reference.Counts.ToDictionary(kv => kv.Key, kv => kv.Value), counts.ToDictionary(kv => kv.Key, kv => kv.Value));
        Assert.Equal(reference.Significant.Select(r => (r.EventTime, r.Notification)), rows.Select(r => (r.EventTime, r.Notification)));
        Assert.Equal(reference.Significant.Count, significant);

        /* #11244: with a cap the newest rows are the ones shown, from the events the store counts and the ones only a shred can read, and the
           whole window's SHRINK count is still reported. */
        var (capped, cappedSignificant, cappedCounts, cappedRaw) = await service.GetMemoryBrokerWithCountsAsync(ServerId, 24, limit: 3);
        Assert.Equal(reference.Raw, cappedRaw);
        Assert.Equal(reference.Counts.ToDictionary(kv => kv.Key, kv => kv.Value), cappedCounts.ToDictionary(kv => kv.Key, kv => kv.Value));
        Assert.Equal(reference.Significant.Take(3).Select(r => (r.EventTime, r.Notification)), capped.Select(r => (r.EventTime, r.Notification)));
        Assert.Equal(reference.Significant.Count, cappedSignificant);
    }

    /// <summary>Stores broker events as the collector's own write does (<c>RemoteCollectorService.AppendRows</c>), the stored notification column included.</summary>
    private async Task StoreThroughTheCollectorAsync(IReadOnlyList<(string Xml, DateTime EventTime)> events, DateTime collectionTime)
    {
        var context = CollectorTestContext.Make(new RecordingCollectorDeltaCalculator());
        var rows = events.Select(e => new SystemHealthEventsCollector.Row { EventTime = e.EventTime, EventType = SystemHealthParser.MemoryBrokerEvent, EventXml = e.Xml }).ToList();

        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        var written = 0;
        using (var appender = connection.CreateAppender("system_health_events"))
        {
            RemoteCollectorService.AppendRows(appender, SystemHealthEventsCollector.Instance, rows, ServerId, "TestSrv", collectionTime, context, true, ref written);
        }

        Assert.Equal(rows.Count, written);
    }

    private async Task ExecuteAsync(string sql, params object[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values)
            cmd.Parameters.Add(new DuckDBParameter { Value = v });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<long> CountRowsAsync(string predicate)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT COUNT(*) FROM system_health_events WHERE " + predicate;
        return Convert.ToInt64(await cmd.ExecuteScalarAsync());
    }

    /// <summary>
    /// #11244: an event the store holds twice counts once when the collector wrote its stored notification, as it does with no column. The first copy
    /// of an event, or a later one, or both may be the row that has the column, and the read answers three events each time.
    /// </summary>
    [Fact]
    public async Task EventsStoredMoreThanOnce_WithTheColumnFilled_CountOnce_11244()
    {
        var oneLine = OneLine(LoadFixture("memory_broker.xml"));
        var xmls = new[]
        {
            oneLine,
            oneLine.Replace(">STABLE<", ">GROW<", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", ">SHRINK<", StringComparison.Ordinal),
        };
        var copies = new[] { 2, 1, 1 };
        var now = DateTime.UtcNow;

        /* The first copy of every event, then each later copy a minute after the one before it, as a re-read stores it. */
        for (var copy = 0; copy <= 2; copy++)
        {
            var batch = new List<(string Xml, DateTime EventTime)>();
            for (var i = 0; i < xmls.Length; i++)
            {
                if (copy <= copies[i])
                    batch.Add((xmls[i], now.AddHours(-(i + 1))));
            }

            await StoreThroughTheCollectorAsync(batch, now.AddMinutes(copy));
        }

        Assert.Equal(7, await CountRowsAsync("plain_notification IS NOT NULL"));
        var service = new LocalDataService(_duckDb);

        async Task AssertOnceAsync()
        {
            var (rows, significant, counts, raw) = await service.GetMemoryBrokerWithCountsAsync(ServerId, 24);
            Assert.Equal(3, raw);
            Assert.Equal(new Dictionary<string, int> { ["GROW"] = 1, ["SHRINK"] = 1, ["STABLE"] = 1 }, counts.ToDictionary(kv => kv.Key, kv => kv.Value));
            Assert.Equal(new[] { "SHRINK" }, rows.Select(r => r.Notification));
            Assert.Equal(1, significant);

            var (cappedRows, _, cappedCounts, cappedRaw) = await service.GetMemoryBrokerWithCountsAsync(ServerId, 24, limit: 1);
            Assert.Equal(3, cappedRaw);
            Assert.Equal(new Dictionary<string, int> { ["GROW"] = 1, ["SHRINK"] = 1, ["STABLE"] = 1 }, cappedCounts.ToDictionary(kv => kv.Key, kv => kv.Value));
            Assert.Equal(new[] { "SHRINK" }, cappedRows.Select(r => r.Notification));
        }

        await AssertOnceAsync();

        /* The first-collected copy is the row the copies rule keeps: with its column NULL and the later copies filled, and then with every column NULL. */
        await ExecuteAsync("UPDATE system_health_events SET plain_notification = NULL WHERE collection_time <= $1", now);
        Assert.Equal(3, await CountRowsAsync("plain_notification IS NULL"));
        await AssertOnceAsync();

        await ExecuteAsync("UPDATE system_health_events SET plain_notification = NULL");
        await AssertOnceAsync();
    }

    /// <summary>
    /// #11244: a row with the column filled is counted by the column and its XML is not read, and the XML of only the newest plain SHRINK rows comes back.
    /// The XML of every row here says STABLE and the columns say otherwise, so a count that read the XML would answer STABLE for all of them.
    /// </summary>
    [Fact]
    public async Task RowsWithTheColumnFilled_AreCountedByTheColumn_AndOnlyTheNewestShrinksComeBackAsXml_11244()
    {
        var oneLine = OneLine(LoadFixture("memory_broker.xml"));
        var now = DateTime.UtcNow;
        await StoreThroughTheCollectorAsync(Enumerable.Range(1, 8).Select(i => (oneLine, now.AddMinutes(-i))).ToList(), now);

        /* Newest first: two GROW, four SHRINK, two STABLE. */
        await ExecuteAsync("UPDATE system_health_events SET plain_notification = 'GROW' WHERE event_time > $1", now.AddMinutes(-2.5));
        await ExecuteAsync("UPDATE system_health_events SET plain_notification = 'SHRINK' WHERE event_time <= $1 AND event_time > $2", now.AddMinutes(-2.5), now.AddMinutes(-6.5));

        var service = new LocalDataService(_duckDb);
        var (counted, xmls) = await service.ReadBrokerEventsForCountingAsync(ServerId, now.AddHours(-1), now.AddMinutes(1), limit: 2);

        Assert.Equal(new Dictionary<string, int> { ["GROW"] = 2, ["SHRINK"] = 4, ["STABLE"] = 2 }, counted.ToDictionary(c => c.Notification, c => c.Events));
        Assert.Equal(2, xmls.Count);
        Assert.All(xmls, x => Assert.True(x.IsPlainShrink));
    }

    /// <summary>
    /// #11244: the read runs the copies probe and the statements that follow it in one snapshot. A collector run that stores a copy of an event
    /// between them (appends take the store's read lock, as the read does, so nothing stops it) must not make the event count twice: the probe found
    /// no copy, so the statements read the view without the copies rule, and a copy they could see would be counted again. The copy is stored by
    /// the real collector write from the test seam that runs between the probe and the statements, with no wait.
    /// </summary>
    [Fact]
    public async Task ACopyStoredBetweenTheProbeAndTheStatements_IsNotCounted_11244()
    {
        var oneLine = OneLine(LoadFixture("memory_broker.xml"));
        var xmls = new[]
        {
            oneLine,
            oneLine.Replace(">STABLE<", ">GROW<", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", ">SHRINK<", StringComparison.Ordinal),
        };
        var now = DateTime.UtcNow;
        await StoreThroughTheCollectorAsync(xmls.Select((xml, i) => (xml, now.AddHours(-(i + 1)))).ToList(), now);

        var service = new LocalDataService(_duckDb);
        var storedTheCopy = false;
        service.AfterBrokerCopiesProbeForTests = () =>
        {
            /* Synchronous on the reading thread: the store's read lock belongs to it, and the append takes none of its own here, as the collector's does not. */
            var context = CollectorTestContext.Make(new RecordingCollectorDeltaCalculator());
            var copy = new List<SystemHealthEventsCollector.Row>
            {
                new() { EventTime = now.AddHours(-1), EventType = SystemHealthParser.MemoryBrokerEvent, EventXml = xmls[0] },
            };
            using var connection = _duckDb.CreateConnection();
            connection.Open();
            var written = 0;
            using (var appender = connection.CreateAppender("system_health_events"))
            {
                RemoteCollectorService.AppendRows(appender, SystemHealthEventsCollector.Instance, copy, ServerId, "TestSrv", now.AddMinutes(1), context, true, ref written);
            }

            storedTheCopy = written == 1;
        };

        var (rows, _, counts, raw) = await service.GetMemoryBrokerWithCountsAsync(ServerId, 24);

        Assert.True(storedTheCopy);
        Assert.Equal(4, await CountRowsAsync("event_type = '" + SystemHealthParser.MemoryBrokerEvent + "'"));
        Assert.Equal(3, raw);
        Assert.Equal(new Dictionary<string, int> { ["GROW"] = 1, ["SHRINK"] = 1, ["STABLE"] = 1 }, counts.ToDictionary(kv => kv.Key, kv => kv.Value));
        Assert.Equal(new[] { "SHRINK" }, rows.Select(r => r.Notification));
    }

    /// <summary>
    /// #11244: an event the store holds twice (a collector run that read it again, the same server, event time and XML with a later collection_time) counts
    /// once, whether the store counts it or the read shreds it. The count in the store reads the events through the copies rule, so a plain STABLE, a plain
    /// GROW and a SHRINK, each stored twice and one of them three times, answer three events.
    /// </summary>
    [Fact]
    public async Task EventsStoredMoreThanOnce_CountOnce_11244()
    {
        var oneLine = OneLine(LoadFixture("memory_broker.xml"));
        var events = new[]
        {
            (Xml: oneLine, Copies: 2),
            (Xml: oneLine.Replace(">STABLE<", ">GROW<", StringComparison.Ordinal), Copies: 1),
            (Xml: oneLine.Replace(">STABLE<", ">SHRINK<", StringComparison.Ordinal), Copies: 1),
        };

        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync();
            long id = 0;
            var now = DateTime.UtcNow;
            for (var i = 0; i < events.Length; i++)
            {
                /* The first copy, then each later copy a minute after the one before it, as a re-read stores it. */
                for (var copy = 0; copy <= events[i].Copies; copy++)
                {
                    using var cmd = connection.CreateCommand();
                    cmd.CommandText = @"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $6::TIMESTAMP + to_minutes($3), $2, 'TestSrv', $6::TIMESTAMP - to_hours($4), $5, $7)";
                    cmd.Parameters.Add(new DuckDBParameter { Value = ++id });
                    cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                    cmd.Parameters.Add(new DuckDBParameter { Value = (long)copy });
                    cmd.Parameters.Add(new DuckDBParameter { Value = (long)i + 1 });
                    cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.MemoryBrokerEvent });
                    cmd.Parameters.Add(new DuckDBParameter { Value = now });
                    cmd.Parameters.Add(new DuckDBParameter { Value = events[i].Xml });
                    await cmd.ExecuteNonQueryAsync();
                }
            }
        }

        /* Three stored rows for the first event and two each for the others, one event apiece. */
        var service = new LocalDataService(_duckDb);
        var (rows, _, counts, raw) = await service.GetMemoryBrokerWithCountsAsync(ServerId, 24);

        Assert.Equal(3, raw);
        Assert.Equal(new Dictionary<string, int> { ["GROW"] = 1, ["SHRINK"] = 1, ["STABLE"] = 1 }, counts.ToDictionary(kv => kv.Key, kv => kv.Value));
        Assert.Equal(new[] { "SHRINK" }, rows.Select(r => r.Notification));
    }

    /// <summary>
    /// #11244: the store itself counts a plain STABLE or GROW event, so its XML never crosses into .NET, and only a SHRINK comes back as XML. If
    /// the pattern the store matches stops matching, every event falls back to the .NET shred, the counts stay right and every other test stays
    /// green, so this asks the store read directly: the plain events must come back as counts and only the SHRINK as XML.
    /// </summary>
    [Fact]
    public async Task PlainBrokerEvents_AreCountedInTheStore_OnlyShrinkComesBackAsXml_11244()
    {
        var oneLine = OneLine(LoadFixture("memory_broker.xml"));
        var events = new[]
        {
            oneLine,
            oneLine,
            oneLine.Replace(">STABLE<", ">GROW<", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", ">GROW<", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", ">GROW<", StringComparison.Ordinal),
            oneLine.Replace(">STABLE<", ">SHRINK<", StringComparison.Ordinal),
        };

        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync();
            for (var i = 0; i < events.Length; i++)
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = @"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, now()::TIMESTAMP, $2, 'TestSrv', $3::TIMESTAMP - to_minutes($1), $4, $5)";
                cmd.Parameters.Add(new DuckDBParameter { Value = (long)i + 1 });
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
                cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.MemoryBrokerEvent });
                cmd.Parameters.Add(new DuckDBParameter { Value = events[i] });
                await cmd.ExecuteNonQueryAsync();
            }
        }

        var service = new LocalDataService(_duckDb);
        var now = DateTime.UtcNow;
        var (counted, xmls) = await service.ReadBrokerEventsForCountingAsync(ServerId, now.AddHours(-24), now);

        Assert.Equal(new Dictionary<string, int> { ["GROW"] = 3, ["SHRINK"] = 1, ["STABLE"] = 2 }, counted.ToDictionary(c => c.Notification, c => c.Events));
        var (xml, isPlainShrink) = Assert.Single(xmls);
        Assert.True(isPlainShrink);
        Assert.Contains(">SHRINK<", xml, StringComparison.Ordinal);
    }

    /// <summary>The broker event in the real shape: 13 data elements and then the empty call_stack data element, which SQL Server
    /// serializes with a self-closing value, all on one line.</summary>
    private static string RealShape(string notification) =>
        OneLine(LoadFixture("memory_broker.xml"))
            .Replace("<data name=\"broker\">", "<data name=\"delta_memory\"><type name=\"int64\" package=\"package0\"/><value>4096</value></data><data name=\"broker\">", StringComparison.Ordinal)
            .Replace("<value>STABLE</value>", "<value>" + notification + "</value>", StringComparison.Ordinal)
            .Replace("</event>", "<data name=\"call_stack\"><value/></data></event>", StringComparison.Ordinal);

    /// <summary>
    /// #11244: every stored broker event ends with the empty call_stack data element, which SQL Server writes as a self-closing value. An event
    /// in that real shape is plain: the store counts it by its notification, so only the SHRINK comes back as XML and the counts and rows are
    /// those of shredding every event. An event whose notification is the empty self-closing value has no value to read (it is not given the
    /// value of the data element after it) and counts under no notification, as a full shred counts it. Darling's twin is
    /// <c>RealShapeBrokerEvents_AreCountedInTheStore_AnswerWhatParsingEveryEventAnswers_11244</c>.
    /// </summary>
    [Fact]
    public async Task RealShapeBrokerEvents_AreCountedInTheStore_AnswerWhatShreddingEveryEventAnswers_11244()
    {
        var events = new[]
        {
            RealShape("STABLE"), RealShape("STABLE"),
            RealShape("GROW"), RealShape("GROW"), RealShape("GROW"),
            RealShape("SHRINK"), RealShape("SHRINK"),
            RealShape("STABLE").Replace("<data name=\"notification\"><value>STABLE</value>","<data name=\"notification\"><value/>", StringComparison.Ordinal),
        };

        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync();
            for (var i = 0; i < events.Length; i++)
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = @"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, now()::TIMESTAMP, $2, 'TestSrv', $3::TIMESTAMP - to_minutes($1), $4, $5)";
                cmd.Parameters.Add(new DuckDBParameter { Value = (long)i + 1 });
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
                cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.MemoryBrokerEvent });
                cmd.Parameters.Add(new DuckDBParameter { Value = events[i] });
                await cmd.ExecuteNonQueryAsync();
            }
        }

        Assert.Contains("<value/>", events[^1], StringComparison.Ordinal);
        Assert.DoesNotContain("<value>STABLE</value>", events[^1], StringComparison.Ordinal);

        var service = new LocalDataService(_duckDb);
        var now = DateTime.UtcNow;
        var (counted, xmls) = await service.ReadBrokerEventsForCountingAsync(ServerId, now.AddHours(-24), now);

        Assert.Equal(2, counted.Single(c => c.Notification == "STABLE").Events);
        Assert.Equal(3, counted.Single(c => c.Notification == "GROW").Events);
        Assert.Equal(2, counted.Single(c => c.Notification == "SHRINK").Events);
        Assert.Equal(2, xmls.Count);
        Assert.All(xmls, x => Assert.True(x.IsPlainShrink));

        var reference = await ShredEveryEventAsync();
        Assert.Equal(1, reference.Counts[SystemHealthSignificance.NoBrokerNotification]);
        var (rows, significant, counts, raw) = await service.GetMemoryBrokerWithCountsAsync(ServerId, 24);
        Assert.Equal(events.Length, raw);
        Assert.Equal(reference.Raw, raw);
        Assert.Equal(reference.Counts.ToDictionary(kv => kv.Key, kv => kv.Value), counts.ToDictionary(kv => kv.Key, kv => kv.Value));
        Assert.Equal(reference.Significant.Select(r => (r.EventTime, r.BrokerId, r.Notification)), rows.Select(r => (r.EventTime, r.BrokerId, r.Notification)));
        Assert.Equal(reference.Significant.Count, significant);
    }

    /// <summary>
    /// #11244: at the SHRINK share a busy server showed (about one broker event in five), the store counts the plain SHRINK events and only the
    /// newest rows the caller shows leave it as XML. The read returns and parses the XML of the shown events, not of every SHRINK in the window,
    /// and the counts and the rows are those of shredding every event. Counted through the store read and the shred, not by a timing.
    /// </summary>
    [Fact]
    public async Task ShrinkHeavyWeek_ReturnsAndShredsOnlyTheShownEvents_AnswersWhatShreddingEveryEventAnswers_11244()
    {
        await SeedWeekAsync(brokerEvents: 4000, shrinkEvery: 5, otherEvents: 1000, brokerXml: OneLine(LoadFixture("memory_broker.xml")));
        var reference = await ShredEveryEventAsync();
        Assert.Equal(800, reference.Significant.Count);

        var service = new LocalDataService(_duckDb);
        var now = DateTime.UtcNow;
        var (counted, xmls) = await service.ReadBrokerEventsForCountingAsync(ServerId, now.AddHours(-168), now, limit: 50);
        Assert.Equal(50, xmls.Count);
        Assert.All(xmls, x => Assert.True(x.IsPlainShrink));
        Assert.Equal(800, counted.Single(c => c.Notification == "SHRINK").Events);

        var shredded = 0;
        var (rows, significant, counts, raw) = await service.GetMemoryBrokerWithCountsAsync(ServerId, 168, limit: 50, shred: xml =>
        {
            shredded++;
            return SystemHealthParser.ParseMemoryBroker(xml);
        });

        Assert.Equal(50, shredded);
        Assert.Equal(reference.Raw, raw);
        Assert.Equal(reference.Counts.ToDictionary(kv => kv.Key, kv => kv.Value), counts.ToDictionary(kv => kv.Key, kv => kv.Value));
        Assert.Equal(reference.Significant.Count, significant);
        Assert.Equal(reference.Significant.Take(50).Select(r => (r.EventTime, r.BrokerId, r.Notification)), rows.Select(r => (r.EventTime, r.BrokerId, r.Notification)));
    }
}
