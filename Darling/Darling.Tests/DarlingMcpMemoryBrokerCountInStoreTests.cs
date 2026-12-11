/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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
/// #11244: get_health_parser_memory_broker counts the plain STABLE and GROW events in PostgreSQL and shreds only the rest. This seeds broker
/// events in every shape that could split the store's pattern from the .NET one (plain STABLE, GROW and SHRINK, an empty value, an entity,
/// a CDATA section, a comment, two notification nodes, no notification node, a text element, non-ASCII, a trailing newline, a leading blank,
/// a stored copy) and asserts the tool answers what shredding every seeded event in .NET answers, and that the store itself decides each event
/// the way the .NET gate does, so a pattern PostgreSQL reads differently shows here and not only as a slower read.
/// Lite's twin is <c>MemoryBrokerSeededReadTests</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpMemoryBrokerCountInStoreTests
{
    private const string ServerName = "darling-mcp-broker-count-in-store";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string Grow = "<value>GROW</value>";

    /// <summary>The seeded events: each a variant of the real broker fixture with its own timestamp attribute, so the newest-first order is checkable.</summary>
    private static List<string> Variants(string b)
    {
        var typedNotification = "<data name=\"notification\"><type name=\"unicode_string\" package=\"package0\"/>" + Grow + "</data>";
        Assert.Contains(typedNotification, b, StringComparison.Ordinal);
        var withValue = (string v) => b.Replace(Grow, v, StringComparison.Ordinal);
        return new List<string>
        {
            b,
            withValue("<value>STABLE</value>"),
            withValue("<value>SHRINK</value>"),
            withValue("<value>STABLE</value>"),
            withValue("<value>SHRINK</value>"),
            withValue("<value></value>"),
            withValue("<value/>"),
            withValue("<value>GR&amp;OW</value>"),
            withValue("<value>&#83;HRINK</value>"),
            withValue("<value><![CDATA[SHRINK]]></value>"),
            withValue("<value>SH<!-- c -->RINK</value>"),
            withValue("<value>SHRINK </value>"),
            withValue("<value>GROW\r\nGROW</value>"),
            withValue("<value>GROWé</value>"),
            withValue("<value>SHRINK</value><text>x</text>"),
            withValue("<value>GROW</value><text>GROW</text>"),
            b.Replace(typedNotification, "<data name=\"notification\">" + Grow + "</data>", StringComparison.Ordinal),
            b.Replace(typedNotification, string.Empty, StringComparison.Ordinal),
            b.Replace("</event>", typedNotification.Replace(Grow, "<value>SHRINK</value>", StringComparison.Ordinal) + "</event>", StringComparison.Ordinal),
            b.Replace("<data name=\"broker\">", typedNotification.Replace(Grow, "<value>STABLE</value>", StringComparison.Ordinal) + "<data name=\"broker\">", StringComparison.Ordinal),
            b + "\n",
            b + " \r\n ",
            " " + b,
            "<?xml version=\"1.0\"?>" + b,
            b.Replace("</event>", string.Empty, StringComparison.Ordinal),
            b.Replace("<event ", "<event  ", StringComparison.Ordinal),
            "not xml",
            withValue("<value>GROW</value>"),
            withValue("<value>STABLE</value>"),
            withValue("<value>STABLE</value>"),
            withValue("<value>GROW</value>"),
            withValue("<value>SHRINK</value>"),
        };
    }

    [Fact]
    public async Task OddBrokerEventsAndAStoredCopy_AnswerWhatShreddingEveryEventAnswers_11244()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live broker test.");

        var ct = TestContext.Current.CancellationToken;
        var fixture = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", "real", "memory_broker_ring_buffer_recorded.xml")).Trim();
        var variants = Variants(fixture);
        Assert.True(variants.Count < 60, "each variant takes its own second in the timestamp attribute");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};");
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            const string insert = @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, (now() AT TIME ZONE 'UTC') + make_interval(secs => $7), $2, $3, (now() AT TIME ZONE 'UTC') - $4 * interval '1 minute', $5, $6)";
            var firstId = CollectionIdGenerator.Next() * 1000;
            for (var i = 0; i < variants.Count; i++)
            {
                var xml = variants[i].Replace("timestamp=\"2026-09-24T16:26:29.279Z\"", $"timestamp=\"2026-09-24T16:26:{i:00}.279Z\"", StringComparison.Ordinal);
                await DarlingMcpTestData.ExecAsync(connection, ct, insert, firstId + i, ServerId, ServerName, (double)(i + 1), SystemHealthParser.MemoryBrokerEvent, xml, 0.0);
            }

            /* A stored copy: the same event time and XML as variant 0, a later collection_time. The read returns a row per stored row, as the XML read it
               replaces did, so the answer counts it twice. */
            var copyXml = variants[0].Replace("timestamp=\"2026-09-24T16:26:29.279Z\"", "timestamp=\"2026-09-24T16:26:00.279Z\"", StringComparison.Ordinal);
            await DarlingMcpTestData.ExecAsync(connection, ct, insert, firstId + 900, ServerId, ServerName, 1.0, SystemHealthParser.MemoryBrokerEvent, copyXml, 5.0);

            /* Rows the read has to leave out: another event type, and a broker event older than the window. */
            await DarlingMcpTestData.ExecAsync(connection, ct, insert, firstId + 901, ServerId, ServerName, 2.0, SystemHealthParser.WaitInfoEvent, variants[2], 0.0);
            await DarlingMcpTestData.ExecAsync(connection, ct, insert, firstId + 902, ServerId, ServerName, 60.0 * 30, SystemHealthParser.MemoryBrokerEvent, variants[2], 0.0);

            var stored = new List<string>();
            await using (var command = new NpgsqlCommand(
                "SELECT event_xml FROM system_health_events WHERE server_id = $1 AND event_type = $2 AND event_time > (now() AT TIME ZONE 'UTC') - interval '24 hours' ORDER BY event_time DESC", connection))
            {
                command.Parameters.AddWithValue(ServerId);
                command.Parameters.AddWithValue(SystemHealthParser.MemoryBrokerEvent);
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                    stored.Add(reader.GetString(0));
            }

            Assert.Equal(variants.Count + 1, stored.Count);

            /* What shredding every event answers. */
            var all = stored.Select(SystemHealthParser.ParseMemoryBroker).Where(r => r != null).Select(r => r!).ToList();
            var expectedCounts = SystemHealthSignificance.CountBrokerNotifications(all).ToDictionary(kv => kv.Key, kv => kv.Value);
            var expectedRows = all.Where(SystemHealthSignificance.IsSignificant).Select(r => (r.EventTime?.ToString("o"), r.Notification)).ToList();
            Assert.Contains(expectedCounts, kv => kv.Key == "SHRINK");
            Assert.Contains(expectedCounts, kv => kv.Key == "GROW");
            Assert.Contains(expectedCounts, kv => kv.Key == "STABLE");
            Assert.Contains(expectedCounts, kv => kv.Key == SystemHealthSignificance.NoBrokerNotification);

            var broker = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetMemoryBroker(postgres, ServerName, hours_back: 24, limit: 500, cancellationToken: ct)).RootElement;
            Assert.Equal(stored.Count, broker.GetProperty("events_in_window").GetInt32());
            Assert.Equal(expectedCounts, broker.GetProperty("notification_counts").EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetInt32()));
            Assert.Equal(expectedRows.Count, broker.GetProperty("event_count").GetInt32());
            Assert.Equal(expectedRows,
                broker.GetProperty("events").EnumerateArray().Select(e => (e.GetProperty("event_time").GetString(), e.GetProperty("notification").GetString())).ToList());

            /* The store decides each event as the .NET gate does: the events .NET counts without a shred are the ones the statement counts, by notification, and
               every event .NET shreds comes back as XML. Without this the fallback would hide a pattern PostgreSQL reads differently, and the read would only be slow. */
            var shreddedByGate = 0;
            var countedByGate = new List<MemoryBrokerRecord>();
            foreach (var xml in stored)
            {
                var before = shreddedByGate;
                var record = SystemHealthSignificance.ShredBrokerForCounting(xml, x => { shreddedByGate++; return SystemHealthParser.ParseMemoryBroker(x); });
                if (shreddedByGate == before && record != null)
                    countedByGate.Add(record);
            }

            var (counted, xmls) = await DarlingSystemHealthReader.ReadBrokerEventsForCountingAsync(
                postgres, ServerId, DateTime.UtcNow.AddHours(-24), DateTime.UtcNow.AddMinutes(5), ct);
            Assert.NotEmpty(countedByGate);
            Assert.Equal(shreddedByGate, xmls.Count);
            var storeCounts = new SortedDictionary<string, int>(StringComparer.Ordinal);
            foreach (var (notification, events) in counted)
                SystemHealthSignificance.AddBrokerNotificationCount(storeCounts, notification, events);
            Assert.Equal(SystemHealthSignificance.CountBrokerNotifications(countedByGate).ToDictionary(kv => kv.Key, kv => kv.Value), storeCounts.ToDictionary(kv => kv.Key, kv => kv.Value));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DarlingMcpTestData.ExecAsync(cleanup, cleanupCt, $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};"));
        }
    }
}
