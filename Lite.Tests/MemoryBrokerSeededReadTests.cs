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
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using DuckDB.NET.Data;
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

    /// <summary>
    /// Seeds <paramref name="brokerEvents"/> broker events over the last week (a SHRINK every <paramref name="shrinkEvery"/>th, GROW and STABLE
    /// for the rest) and <paramref name="otherEvents"/> events of other kinds, all with distinct XML.
    /// </summary>
    private async Task SeedWeekAsync(int brokerEvents, int shrinkEvery, int otherEvents)
    {
        var broker = LoadFixture("memory_broker.xml");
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

        var weekSeconds = 7 * 24 * 3600;
        await Insert(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
SELECT i, now()::TIMESTAMP, $1, 'TestSrv',
       (now()::TIMESTAMP - to_seconds(((i * $5) // $4)::BIGINT)),
       $2,
       replace(replace($3, '<value>1</value>', '<value>' || i::VARCHAR || '</value>'), '>STABLE<',
               CASE WHEN i % $6 = 0 THEN '>SHRINK<' WHEN i % 3 = 0 THEN '>GROW<' ELSE '>STABLE<' END)
FROM range(1, $4 + 1) AS t(i)",
            ServerId, SystemHealthParser.MemoryBrokerEvent, broker, brokerEvents, weekSeconds, shrinkEvery);

        await Insert(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
SELECT 10000000 + i, now()::TIMESTAMP, $1, 'TestSrv',
       (now()::TIMESTAMP - to_seconds(((i * $5) // $4)::BIGINT)),
       CASE WHEN i % 2 = 0 THEN $2 ELSE $3 END,
       CASE WHEN i % 2 = 0 THEN $6 ELSE $7 END || '<!-- ' || i::VARCHAR || ' -->'
FROM range(1, $4 + 1) AS t(i)",
            ServerId, SystemHealthParser.WaitInfoEvent, SystemHealthParser.ErrorReportedEvent, otherEvents, weekSeconds, waitInfo, error);
    }

    [Fact]
    public async Task Measure_11244()
    {
        var sb = new StringBuilder();
        await SeedWeekAsync(brokerEvents: 120_000, shrinkEvery: 400, otherEvents: 120_000);
        var service = new LocalDataService(_duckDb);

        for (var run = 0; run < 3; run++)
        {
            var sw = Stopwatch.StartNew();
            var (rows, counts, raw) = await service.GetMemoryBrokerWithCountsAsync(ServerId, 168);
            sb.AppendLine($"run {run}: {sw.ElapsedMilliseconds} ms rows={rows.Count} raw={raw} counts={string.Join(",", counts.Select(kv => kv.Key + "=" + kv.Value))}");
        }

        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync();
            var where = "server_id = $1 AND event_time > $2 AND event_time <= $3 AND event_type = $4 AND event_xml IS NOT NULL";
            var sql = "SELECT event_xml FROM " + StoredEventCopies.SystemHealthEvents(where) + " AS ev ORDER BY event_time DESC";
            var sw = Stopwatch.StartNew();
            using (var cmd = connection.CreateCommand())
            {
                cmd.CommandText = sql;
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddHours(-168) });
                cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
                cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.MemoryBrokerEvent });
                var n = 0;
                using var reader = await cmd.ExecuteReaderAsync();
                while (await reader.ReadAsync()) { reader.GetString(0); n++; }
                sb.AppendLine($"statement only: {sw.ElapsedMilliseconds} ms rows={n}");
            }

            var xml = new List<string>();
            using (var cmd = connection.CreateCommand())
            {
                cmd.CommandText = sql;
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddHours(-168) });
                cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
                cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.MemoryBrokerEvent });
                using var reader = await cmd.ExecuteReaderAsync();
                while (await reader.ReadAsync()) xml.Add(reader.GetString(0));
            }
            sw.Restart();
            var parsed = 0;
            foreach (var x in xml) if (SystemHealthParser.ParseMemoryBroker(x) != null) parsed++;
            sb.AppendLine($"shred only: {sw.ElapsedMilliseconds} ms parsed={parsed}");

            using (var cmd = connection.CreateCommand())
            {
                cmd.CommandText = "EXPLAIN ANALYZE " + sql;
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddHours(-168) });
                cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
                cmd.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.MemoryBrokerEvent });
                using var reader = await cmd.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                    for (var i = 0; i < reader.FieldCount; i++)
                        sb.AppendLine(reader.GetValue(i)?.ToString());
            }
        }

        File.WriteAllText(Path.Combine(AppContext.BaseDirectory, "mb_report_11244.txt"), sb.ToString());
        Assert.Fail("measured");
    }
}
