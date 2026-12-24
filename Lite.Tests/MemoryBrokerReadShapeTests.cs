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
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #11244: the memory broker store read and the last-capture read answer what they always answered, whichever statement shape reads the store.
/// Each test seeds its own store and pins the expected answer as literal values. The store read counts through the copies rule only when a
/// (server, event time) of the window holds two rows, reads the notification with instr and substr when the first notification node is directly
/// followed by a value, and counts every event once; the last capture asks the hot table first and the view when the archive may be newer.
/// </summary>
[Collection(StoreLockRendezvousCollection.Name)]
public sealed class MemoryBrokerReadShapeTests : IDisposable
{
    private const int ServerId = 11244;

    /// <summary>The end of every window below.</summary>
    private static readonly DateTime End = new(2026, 3, 1, 12, 0, 0, DateTimeKind.Unspecified);

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private long _nextId = 1;
    private int _archiveFiles;

    public MemoryBrokerReadShapeTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _duckDb.CreateArchiveViewsAsync().GetAwaiter().GetResult();
        _service = new LocalDataService(_duckDb);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static string OneLine(string xml) => Regex.Replace(xml.Trim(), @">\s+<", "><");

    /// <summary>The broker fixture in the one-line shape SQL Server writes, with <paramref name="id"/> as its id value and
    /// <paramref name="notification"/> as its notification value.</summary>
    private static string Xml(int id, string notification = "STABLE") =>
        OneLine(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", "memory_broker.xml")))
            .Replace("<data name=\"id\"><value>1</value>", $"<data name=\"id\"><value>{id}</value>", StringComparison.Ordinal)
            .Replace("<value>STABLE</value>", $"<value>{notification}</value>", StringComparison.Ordinal);

    private static string IdOf(string xml) => Regex.Match(xml, "<data name=\"id\"><value>([0-9]+)</value>").Groups[1].Value;

    private async Task ExecuteAsync(string sql, params object[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values)
            cmd.Parameters.Add(new DuckDBParameter { Value = v });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private Task InsertAsync(DateTime eventTime, string xml, DateTime? collectedAt = null, int serverId = ServerId) =>
        ExecuteAsync(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, 'TestSrv', $4, $5, $6)",
            _nextId++, collectedAt ?? eventTime.AddSeconds(5), serverId, eventTime, SystemHealthParser.MemoryBrokerEvent, xml);

    /// <summary>Moves the hot rows that match <paramref name="where"/> into one Parquet archive file and rebuilds the views.</summary>
    private async Task<string> ArchiveAsync(string where)
    {
        var path = Path.Combine(_archiveDir, $"2026010{++_archiveFiles}_000000_system_health_events.parquet").Replace("\\", "/");
        await ExecuteAsync($"COPY (SELECT * FROM system_health_events WHERE {where}) TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET)");
        await ExecuteAsync($"DELETE FROM system_health_events WHERE {where}");
        await _duckDb.CreateArchiveViewsAsync();
        return path;
    }

    private async Task<(Dictionary<string, int> Counted, List<(bool IsPlainShrink, string Id)> Xmls)> ReadAsync(int? limit = null)
    {
        var (counted, xmls) = await _service.ReadBrokerEventsForCountingAsync(ServerId, End.AddHours(-24), End, limit);
        return (counted.ToDictionary(c => c.Notification, c => c.Events), xmls.Select(x => (x.IsPlainShrink, IdOf(x.Xml))).ToList());
    }

    /// <summary>
    /// Stored copies (the same event stored again by a later collector run) count once, and two different events that share an event time both
    /// count. The window holds a (server, event time) with two rows, so the copies rule runs. Passes on the code before the change too.
    /// </summary>
    [Fact]
    public async Task StoredCopies_CountOnce_AndDistinctEventsAtOneTimeBothCount()
    {
        /* id 1 STABLE and id 3 SHRINK are each stored twice, id 2 GROW and id 4 STABLE once, and id 5 STABLE and id 6 GROW share one event time. */
        await InsertAsync(End.AddMinutes(-10), Xml(1));
        await InsertAsync(End.AddMinutes(-10), Xml(1), collectedAt: End.AddMinutes(-9));
        await InsertAsync(End.AddMinutes(-20), Xml(2, "GROW"));
        await InsertAsync(End.AddMinutes(-30), Xml(3, "SHRINK"));
        await InsertAsync(End.AddMinutes(-30), Xml(3, "SHRINK"), collectedAt: End.AddMinutes(-29));
        await InsertAsync(End.AddMinutes(-40), Xml(4));
        await InsertAsync(End.AddMinutes(-50), Xml(5));
        await InsertAsync(End.AddMinutes(-50), Xml(6, "GROW"));

        var (counted, xmls) = await ReadAsync();

        Assert.Equal(new Dictionary<string, int> { ["GROW"] = 2, ["SHRINK"] = 1, ["STABLE"] = 3 }, counted);
        Assert.Equal(new[] { (true, "3") }, xmls);
    }

    /// <summary>
    /// A window with no (server, event time) holding two rows counts every event, and the newest <c>limit</c> plain SHRINK events come back as XML,
    /// newest first. Another server's row at the same event time is not a copy. Passes on the code before the change too.
    /// </summary>
    [Fact]
    public async Task NoCopies_CountsEveryEvent_AndReturnsTheNewestShrinksAsXml()
    {
        await InsertAsync(End.AddMinutes(-10), Xml(1));
        await InsertAsync(End.AddMinutes(-20), Xml(2, "GROW"));
        await InsertAsync(End.AddMinutes(-30), Xml(3, "SHRINK"));
        await InsertAsync(End.AddMinutes(-40), Xml(4));
        await InsertAsync(End.AddMinutes(-50), Xml(5, "SHRINK"));
        await InsertAsync(End.AddMinutes(-60), Xml(6, "SHRINK"));
        await InsertAsync(End.AddMinutes(-10), Xml(7), serverId: ServerId + 1);

        var (counted, xmls) = await ReadAsync(limit: 2);

        Assert.Equal(new Dictionary<string, int> { ["GROW"] = 1, ["SHRINK"] = 3, ["STABLE"] = 2 }, counted);
        Assert.Equal(new[] { (true, "3"), (true, "5") }, xmls);
    }

    /// <summary>
    /// An event whose first notification node is not directly followed by a value reads its notification through the pattern: a type element
    /// before the value, an empty self-closing value followed by a later notification node (#11452: the first node is the event's notification and
    /// it is empty, so the later node's value is never read in its place), and a value that is empty. An event that is not in the plain shape
    /// (an entity reference) comes back as XML and is counted by none.
    /// </summary>
    [Fact]
    public async Task EventsOutsideTheDirectValueShape_ReadTheirNotificationThroughThePattern()
    {
        await InsertAsync(End.AddMinutes(-10),
            Xml(1).Replace("<data name=\"notification\"><value>STABLE</value>", "<data name=\"notification\"><type name=\"unicode_string\" package=\"package0\"/><value>GROW</value>", StringComparison.Ordinal));
        await InsertAsync(End.AddMinutes(-20),
            Xml(2).Replace("<data name=\"notification\"><value>STABLE</value></data>", "<data name=\"notification\"><value/></data><data name=\"notification\"><value>GROW</value></data>", StringComparison.Ordinal));
        await InsertAsync(End.AddMinutes(-30), Xml(3, ""));
        await InsertAsync(End.AddMinutes(-40), Xml(4, "&#83;HRINK"));
        await InsertAsync(End.AddMinutes(-50), Xml(5));
        await InsertAsync(End.AddMinutes(-60),
            Xml(6).Replace("<data name=\"notification\"><value>STABLE</value>", "<data name=\"notification\"><type name=\"unicode_string\" package=\"package0\"/><value>SHRINK</value>", StringComparison.Ordinal));

        var (counted, xmls) = await ReadAsync();

        Assert.Equal(new Dictionary<string, int> { ["GROW"] = 1, [""] = 2, ["STABLE"] = 1, ["SHRINK"] = 1 }, counted);
        Assert.Equal(new[] { (false, "4"), (true, "6") }, xmls);
    }

    /// <summary>
    /// A plain event with no notification node is counted under no notification and comes back as XML, next to a counted STABLE. Passes on the
    /// code before the change too.
    /// </summary>
    [Fact]
    public async Task AnEventWithNoNotification_ComesBackAsXml_AndIsCountedByNone()
    {
        await InsertAsync(End.AddMinutes(-10), Xml(1));
        await InsertAsync(End.AddMinutes(-20),
            Xml(2).Replace("<data name=\"notification\"><value>STABLE</value></data>", "", StringComparison.Ordinal));

        var (counted, xmls) = await ReadAsync();

        Assert.Equal(new Dictionary<string, int> { ["STABLE"] = 1 }, counted);
        Assert.Equal(new[] { (false, "2") }, xmls);
    }

    /// <summary>
    /// A window that holds no broker event answers nothing, whatever lies outside it. Passes on the code before the change too.
    /// </summary>
    [Fact]
    public async Task AnEmptyWindow_AnswersNothing()
    {
        await InsertAsync(End.AddHours(-48), Xml(1));
        await InsertAsync(End.AddHours(1), Xml(2, "SHRINK"));

        var (counted, xmls) = await ReadAsync();

        Assert.Empty(counted);
        Assert.Empty(xmls);
    }

    /// <summary>
    /// The hot table holds nothing and the archive holds rows: the last capture is the archive's newest. Passes on the code before the change too.
    /// </summary>
    [Fact]
    public async Task LastCapture_WithAnEmptyHotTable_IsTheArchivesNewest()
    {
        await InsertAsync(End.AddHours(-3), Xml(1), collectedAt: new DateTime(2026, 3, 1, 10, 0, 0));
        await InsertAsync(End.AddHours(-2), Xml(2), collectedAt: new DateTime(2026, 3, 1, 11, 0, 0));
        await ArchiveAsync("server_id = " + ServerId);

        Assert.Equal(new DateTime(2026, 3, 1, 11, 0, 0), await _service.GetLastSystemHealthCaptureAsync(ServerId));
    }

    /// <summary>
    /// An archive row newer than the hot table's newest is the last capture (a restored archive, a clock that stepped back): the hot table
    /// alone would answer the older hot row. Passes on the code before the change, and fails when the last capture reads the hot table first
    /// with no archive check.
    /// </summary>
    [Fact]
    public async Task LastCapture_WithAnArchiveRowNewerThanTheHotMaximum_IsTheArchiveRow()
    {
        await InsertAsync(End.AddHours(-3), Xml(1), collectedAt: new DateTime(2026, 3, 1, 10, 0, 0));
        await InsertAsync(End.AddHours(-2), Xml(2), collectedAt: new DateTime(2026, 3, 1, 11, 0, 0));
        await ArchiveAsync("collection_time >= TIMESTAMP '2026-03-01 10:30:00'");

        Assert.Equal(new DateTime(2026, 3, 1, 11, 0, 0), await _service.GetLastSystemHealthCaptureAsync(ServerId));
    }

    /// <summary>
    /// The hot table is newer than the archive: the last capture is the hot row, and a second read does not open the archive (its file is
    /// replaced by text that is no Parquet, which a read of the view could not parse). Passes on the code before the change for the answer;
    /// the second read throws there, since the view opens the file.
    /// </summary>
    [Fact]
    public async Task LastCapture_WithTheHotTableNewerThanTheArchive_IsTheHotRow_WithoutOpeningTheArchive()
    {
        await InsertAsync(End.AddHours(-3), Xml(1), collectedAt: new DateTime(2026, 3, 1, 10, 0, 0));
        await InsertAsync(End.AddHours(-2), Xml(2), collectedAt: new DateTime(2026, 3, 1, 11, 0, 0));
        var archiveFile = await ArchiveAsync("collection_time < TIMESTAMP '2026-03-01 10:30:00'");

        Assert.Equal(new DateTime(2026, 3, 1, 11, 0, 0), await _service.GetLastSystemHealthCaptureAsync(ServerId));

        File.WriteAllText(archiveFile, "not a parquet file");

        Assert.Equal(new DateTime(2026, 3, 1, 11, 0, 0), await _service.GetLastSystemHealthCaptureAsync(ServerId));
    }
}
