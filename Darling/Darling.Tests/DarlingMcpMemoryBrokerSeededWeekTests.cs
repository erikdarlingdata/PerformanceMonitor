/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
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
/// #11244: get_health_parser_memory_broker over a week of broker events with a few SHRINK among many STABLE and GROW. The tool counts every
/// event by notification value and shows the SHRINK ones, which is what shredding every event answers.
/// Lite's twin is <c>MemoryBrokerSeededReadTests</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpMemoryBrokerSeededWeekTests
{
    private const string ServerName = "darling-mcp-broker-week";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task WeekOfBrokerEvents_CountsEveryNotificationAndShowsTheShrinks_11244()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live broker test.");

        var ct = TestContext.Current.CancellationToken;
        var fixture = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", "real", "memory_broker_ring_buffer_recorded.xml")).Trim();
        Assert.Contains("<value>GROW</value>", fixture, StringComparison.Ordinal);

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};");
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* 2400 events across the last 160 hours: a SHRINK every 80th, a STABLE every 4th of the rest, GROW for the others. */
            const int events = 2400;
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
SELECT $1 + i, now() AT TIME ZONE 'UTC', $2, $3, (now() AT TIME ZONE 'UTC') - make_interval(secs => (i * 160.0 * 3600 / $4)::float8), $5,
       replace(replace($6, '<value>GROW</value>',
           CASE WHEN i % 80 = 0 THEN '<value>SHRINK</value>' WHEN i % 4 = 0 THEN '<value>STABLE</value>' ELSE '<value>GROW</value>' END),
           'timestamp=""2026-09-24T16:26:29.279Z""', 'timestamp=""2026-09-24T16:26:' || lpad((i % 60)::text, 2, '0') || '.279Z""')
FROM generate_series(1, $4::int) AS g(i)",
                CollectionIdGenerator.Next() * 1000, ServerId, ServerName, events, SystemHealthParser.MemoryBrokerEvent, fixture);

            var broker = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetMemoryBroker(postgres, ServerName, hours_back: 168, limit: 500)).RootElement;

            Assert.Equal(events, broker.GetProperty("events_in_window").GetInt32());
            var counts = broker.GetProperty("notification_counts");
            Assert.Equal(events / 80, counts.GetProperty("SHRINK").GetInt32());
            Assert.Equal(events / 4 - events / 80, counts.GetProperty("STABLE").GetInt32());
            Assert.Equal(events - events / 4, counts.GetProperty("GROW").GetInt32());
            Assert.Equal(events, counts.EnumerateObject().Sum(p => p.Value.GetInt32()));
            Assert.Equal(events / 80, broker.GetProperty("event_count").GetInt32());
            Assert.All(broker.GetProperty("events").EnumerateArray(), e => Assert.Equal("SHRINK", e.GetProperty("notification").GetString()));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DarlingMcpTestData.ExecAsync(cleanup, cleanupCt, $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};"));
        }
    }

    /// <summary>
    /// #11244: at the SHRINK share a busy server showed (about one broker event in five), the store counts the plain SHRINK events and only the newest
    /// rows the call shows, plus the oldest one for the window notice, leave it as XML. The counts, the rows and events_in_window are those of
    /// parsing every event. Counted through the store read and the parse seam, not by a timing. Lite's twin is
    /// <c>ShrinkHeavyWeek_ReturnsAndShredsOnlyTheShownEvents_AnswersWhatShreddingEveryEventAnswers_11244</c>.
    /// </summary>
    [Fact]
    public async Task ShrinkHeavyWeek_ReturnsOnlyTheShownXml_AnswersWhatParsingEveryEventAnswers_11244()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live broker test.");

        var ct = TestContext.Current.CancellationToken;
        /* The one-line shape SQL Server writes, which is what the store counts. */
        var fixture = Regex.Replace(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", "real", "memory_broker_ring_buffer_recorded.xml")).Trim(), @">\s+<", "><");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};");
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* 2000 events across the last 160 hours: a SHRINK every 5th, a STABLE every 4th of the rest, GROW for the others, plus two
               events only a full parse can read (a SHRINK spelled with a character reference, and an XML comment inside the value). */
            const int events = 2000;
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
SELECT $1 + i, now() AT TIME ZONE 'UTC', $2, $3, (now() AT TIME ZONE 'UTC') - make_interval(secs => (i * 160.0 * 3600 / $4)::float8), $5,
       replace(replace($6, '<value>GROW</value>',
           CASE WHEN i = 7 THEN '<value>&#83;HRINK</value>' WHEN i = 1000 THEN '<value>SH<!-- c -->RINK</value>'
                WHEN i % 5 = 0 THEN '<value>SHRINK</value>' WHEN i % 4 = 0 THEN '<value>STABLE</value>' ELSE '<value>GROW</value>' END),
           'timestamp=""2026-09-24T16:26:29.279Z""', 'timestamp=""2026-09-24T16:26:' || lpad((i % 60)::text, 2, '0') || '.279Z""')
FROM generate_series(1, $4::int) AS g(i)",
                CollectionIdGenerator.Next() * 1000, ServerId, ServerName, events, SystemHealthParser.MemoryBrokerEvent, fixture);

            /* What parsing every event answers. */
            var all = await DarlingSystemHealthReader.ReadEventXmlAsync(postgres, ServerId, DateTime.UtcNow.AddHours(-168), DateTime.UtcNow.AddMinutes(1), SystemHealthParser.MemoryBrokerEvent, ct);
            var records = all.Select(SystemHealthParser.ParseMemoryBroker).Where(r => r != null).Select(r => r!).ToList();
            var significant = records.Where(SystemHealthSignificance.IsSignificant).ToList();
            var referenceCounts = SystemHealthSignificance.CountBrokerNotifications(records).ToDictionary(kv => kv.Key, kv => kv.Value);
            Assert.Equal(events, all.Count);
            Assert.True(significant.Count > events / 6, "the seed is SHRINK heavy");

            /* The store read: only the 50 newest plain SHRINK events, the oldest one and the two odd events come back as XML. */
            var (counted, xmls) = await DarlingSystemHealthReader.ReadBrokerEventsForCountingAsync(postgres, ServerId, DateTime.UtcNow.AddHours(-168), DateTime.UtcNow.AddMinutes(1), 50, ct);
            /* Every fifth event is a SHRINK, except the one whose value holds a comment, which only a parse reads. */
            Assert.Equal(events / 5 - 1, counted.Single(c => c.Notification == "SHRINK").Events);
            Assert.True(xmls.Count <= 50 + 1 + 2, $"{xmls.Count} XML payloads left the store");
            Assert.Equal(2, xmls.Count(x => !x.IsPlainShrink));

            var json = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetMemoryBroker(postgres, ServerName, hours_back: 168, limit: 50)).RootElement;
            Assert.Equal(events, json.GetProperty("events_in_window").GetInt32());
            Assert.Equal(significant.Count, json.GetProperty("event_count").GetInt32());
            Assert.Equal(referenceCounts, json.GetProperty("notification_counts").EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetInt32()));
            Assert.Equal(significant.Take(50).Select(r => r.EventTime?.ToString("o")), json.GetProperty("events").EnumerateArray().Select(e => e.GetProperty("event_time").GetString()));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DarlingMcpTestData.ExecAsync(cleanup, cleanupCt, $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};"));
        }
    }
    /// <summary>
    /// #11244: SQL Server writes the empty call_stack data element of every broker event as <c>&lt;value/&gt;</c>. An event in that real shape is
    /// plain, so the store counts it by its notification and only the shown SHRINK events leave it as XML, and the counts, the rows and
    /// events_in_window are those of parsing every event. Four odd events ride along: one whose notification is the empty <c>&lt;value/&gt;</c>
    /// (read as no notification, never as the value of the data element after it), one whose value holds a comment, and two whose first
    /// notification node is the empty <c>&lt;value/&gt;</c> with a second notification node after it that holds GROW or SHRINK (#11452: the
    /// first node is the event's notification, so neither is counted as the second node's value). Lite's twin is
    /// <c>RealShapeBrokerEvents_AreCountedInTheStore_AnswerWhatShreddingEveryEventAnswers_11244</c>.
    /// </summary>
    [Fact]
    public async Task RealShapeBrokerEvents_AreCountedInTheStore_AnswerWhatParsingEveryEventAnswers_11244()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live broker test.");

        var ct = TestContext.Current.CancellationToken;
        var fixture = Regex.Replace(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", "real", "memory_broker_ring_buffer_recorded.xml")).Trim(), @">\s+<", "><")
            .Replace("</event>", "<data name=\"call_stack\"><value/></data></event>", StringComparison.Ordinal);
        Assert.EndsWith("<data name=\"call_stack\"><value/></data></event>", fixture, StringComparison.Ordinal);

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};");
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            const int events = 400;
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
SELECT $1 + i, now() AT TIME ZONE 'UTC', $2, $3, (now() AT TIME ZONE 'UTC') - make_interval(secs => (i * 160.0 * 3600 / $4)::float8), $5,
       replace(replace($6, '<value>GROW</value>',
           CASE WHEN i = 3 THEN '<value/>' WHEN i = 200 THEN '<value>SH<!-- c -->RINK</value>'
                WHEN i = 7 THEN '<value/></data><data name=""notification""><value>GROW</value>'
                WHEN i = 11 THEN '<value/></data><data name=""notification""><value>SHRINK</value>'
                WHEN i % 5 = 0 THEN '<value>SHRINK</value>' WHEN i % 4 = 0 THEN '<value>STABLE</value>' ELSE '<value>GROW</value>' END),
           'timestamp=""2026-09-24T16:26:29.279Z""', 'timestamp=""2026-09-24T16:26:' || lpad((i % 60)::text, 2, '0') || '.279Z""')
FROM generate_series(1, $4::int) AS g(i)",
                CollectionIdGenerator.Next() * 1000, ServerId, ServerName, events, SystemHealthParser.MemoryBrokerEvent, fixture);

            var all = await DarlingSystemHealthReader.ReadEventXmlAsync(postgres, ServerId, DateTime.UtcNow.AddHours(-168), DateTime.UtcNow.AddMinutes(1), SystemHealthParser.MemoryBrokerEvent, ct);
            var records = all.Select(SystemHealthParser.ParseMemoryBroker).Where(r => r != null).Select(r => r!).ToList();
            var significant = records.Where(SystemHealthSignificance.IsSignificant).ToList();
            var referenceCounts = SystemHealthSignificance.CountBrokerNotifications(records).ToDictionary(kv => kv.Key, kv => kv.Value);
            Assert.Equal(events, all.Count);
            Assert.Equal(3, referenceCounts[SystemHealthSignificance.NoBrokerNotification]);

            /* The store counts the real-shape events: the plain SHRINK events come back only up to the shown 10 and the oldest, and the only events
               that come back as non-plain XML are the four odd ones: the empty notification, the comment inside SHRINK, and the two whose first
               notification node is empty and whose second one holds GROW or SHRINK (#11452), which the store must not read in the first node's place. */
            var (counted, xmls) = await DarlingSystemHealthReader.ReadBrokerEventsForCountingAsync(postgres, ServerId, DateTime.UtcNow.AddHours(-168), DateTime.UtcNow.AddMinutes(1), 10, ct);
            Assert.Equal(events / 5 - 1, counted.Single(c => c.Notification == "SHRINK").Events);
            Assert.Equal(4, xmls.Count(x => !x.IsPlainShrink));
            Assert.True(xmls.Count <= 10 + 1 + 4, $"{xmls.Count} XML payloads left the store");

            var json = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetMemoryBroker(postgres, ServerName, hours_back: 168, limit: 10)).RootElement;
            Assert.Equal(events, json.GetProperty("events_in_window").GetInt32());
            Assert.Equal(significant.Count, json.GetProperty("event_count").GetInt32());
            Assert.Equal(referenceCounts, json.GetProperty("notification_counts").EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetInt32()));
            Assert.Equal(significant.Take(10).Select(r => r.EventTime?.ToString("o")), json.GetProperty("events").EnumerateArray().Select(e => e.GetProperty("event_time").GetString()));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DarlingMcpTestData.ExecAsync(cleanup, cleanupCt, $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};"));
        }
    }
}
