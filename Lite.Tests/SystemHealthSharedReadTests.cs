using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #14683: the read the System Events tools share takes the archive's XML once, and returns the events the two-scan statement
/// returned. Its own store, because it writes Parquet files and rebuilds the archive views.
/// </summary>
public sealed class SystemHealthSharedReadTests : IAsyncLifetime
{
    private static readonly DateTime Base = new(2026, 6, 1, 0, 0, 0);
    private const string Diagnostics = SystemHealthParser.SpServerDiagnosticsEvent;

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private DuckDbInitializer _initializer = null!;
    private LocalDataService _service = null!;
    private int _nextId;

    /* A batch every 10 minutes for 8 hours. Hours 0 to 4 are archived in two files and hours 3 to 8 are hot, so hour 3 to 4 is in
       both, stored again by a later batch. */
    public async ValueTask InitializeAsync()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        var dbPath = Path.Combine(_tempDir, "test.duckdb");
        _initializer = new DuckDbInitializer(dbPath);
        await _initializer.InitializeFromTemplateAsync();
        using (var connection = new DuckDBConnection($"Data Source={dbPath}"))
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            await SeedAsync(connection, 0, 12, TimeSpan.Zero);
            await ArchiveAsync(connection, "20260601_0200");
            await SeedAsync(connection, 12, 24, TimeSpan.Zero);
            await ArchiveAsync(connection, "20260601_0400");
            await SeedAsync(connection, 18, 24, TimeSpan.FromHours(2));
            await SeedAsync(connection, 24, 48, TimeSpan.Zero);
        }

        await _initializer.CreateArchiveViewsAsync();
        _service = new LocalDataService(_initializer);
    }

    public ValueTask DisposeAsync()
    {
        _initializer.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* Best-effort cleanup */ }
        return ValueTask.CompletedTask;
    }

    private static string Event(string component, string payload, DateTime time) =>
        $"<event name=\"{Diagnostics}\" timestamp=\"{time:yyyy-MM-ddTHH:mm:ss.fff}Z\"><data name=\"component\"><text>{component}</text></data>"
        + $"<data name=\"state\"><text>WARNING</text></data><data name=\"data\"><value>{payload}</value></data></event>";

    private async Task SeedAsync(DuckDBConnection connection, int fromBatch, int toBatch, TimeSpan storedLate)
    {
        var values = new List<string>();
        foreach (var server in new[] { 1, 2 })
        {
            for (var batch = fromBatch; batch < toBatch; batch++)
            {
                var time = Base.AddMinutes(batch * 10);
                var stored = time.AddMinutes(5).AddSeconds(server) + storedLate;
                void Add(string xml, string type = Diagnostics, int laterMicroseconds = 0, TimeSpan batchGap = default) =>
                    values.Add($"({++_nextId}, TIMESTAMP '{stored + batchGap:yyyy-MM-dd HH:mm:ss.ffffff}', {server}, 'S{server}', "
                        + $"TIMESTAMP '{time.AddMicroseconds(laterMicroseconds):yyyy-MM-dd HH:mm:ss.ffffff}', '{type}', '{xml}')");

                var notification = batch % 3 == 0 ? "RESOURCE_MEMPHYSICAL_LOW" : "RESOURCE_MEM_STEADY";
                Add(Event("RESOURCE", $"<resource lastNotification=\"{notification}\" outOfMemoryExceptions=\"{batch}\"/>", time));
                Add(Event("SYSTEM", $"<system latchWarnings=\"{batch}\"/>", time));
                Add(Event("QUERY_PROCESSING", $"<queryProcessing pendingTasks=\"{batch % 25}\"/>", time), laterMicroseconds: 1);
                Add(Event("IO_SUBSYSTEM", $"<ioSubsystem><longestPendingRequests><pendingRequest duration=\"{batch + 1}\" filePath=\"f\"/></longestPendingRequests></ioSubsystem>", time), laterMicroseconds: 1);
                /* Two identical rows of one batch both stay, and so does an event only a later batch stored. */
                Add("<event name=\"twice\"/>");
                Add("<event name=\"twice\"/>");
                Add("<event name=\"late\"/>", batchGap: TimeSpan.FromMinutes(5));
                /* No usable identity, and the withheld marker under two types of one read. */
                Add("");
                Add("", batchGap: TimeSpan.FromMinutes(5));
                Add(SensitiveStatements.PlaceholderText, SystemHealthParser.SchedulerMonitorEvent);
                Add(SensitiveStatements.PlaceholderText, SystemHealthParser.DeadlockedSchedulersEvent, batchGap: TimeSpan.FromMinutes(5));
            }
        }

        await ExecuteAsync(connection, "INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml) VALUES "
            + string.Join(", ", values));
    }

    private async Task ArchiveAsync(DuckDBConnection connection, string stamp)
    {
        var path = Path.Combine(_tempDir, "archive", stamp + "_system_health_events.parquet").Replace("\\", "/");
        await ExecuteAsync(connection, $"COPY system_health_events TO '{path}' (FORMAT PARQUET)");
        await ExecuteAsync(connection, "DELETE FROM system_health_events");
    }

    private static async Task ExecuteAsync(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /* The last column of every row. */
    private async Task<List<object>> QueryAsync(string sql, int server, DateTime start, DateTime end, string[] types)
    {
        using var connection = _initializer.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in new object[] { server, start, end }.Concat(types))
            command.Parameters.Add(new DuckDBParameter { Value = value });
        using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        var rows = new List<object>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
            rows.Add(reader.GetValue(reader.FieldCount - 1));
        return rows;
    }

    private static string TwoScans(int types) =>
        StoredEventCopies.SystemHealthEvents("server_id = $1 AND event_time > $2 AND event_time <= $3 AND event_type IN ("
            + string.Join(", ", Enumerable.Range(4, types).Select(i => "$" + i)) + ") AND event_xml IS NOT NULL");

    /* Server, then the window's hours: all archived, in both, only copied rows, all hot, everything, one time, empty. */
    public static TheoryData<int, double, double> Windows => new()
    {
        { 1, -1, 2.5 }, { 2, 2.5, 4.5 }, { 1, 3, 3.9 }, { 2, 5, 9 }, { 1, -1, 9 }, { 2, 0.99, 1.01 }, { 1, 20, 21 },
    };

    [Theory]
    [MemberData(nameof(Windows))]
    public async Task TheSharedReads_ReturnTheEventsTheTwoScanStatementReturns(int server, double fromHour, double toHour)
    {
        var (start, end) = (Base.AddHours(fromHour), Base.AddHours(toHour));
        foreach (var type in new[] { Diagnostics, SystemHealthParser.SchedulerMonitorEvent })
        {
            var types = SystemHealthParser.StoredTypes(type);
            var expected = (await QueryAsync($"SELECT event_xml FROM {TwoScans(types.Length)} AS ev", server, start, end, types)).Cast<string>().ToList();
            Assert.Equal(fromHour >= 20, expected.Count == 0);

            var actual = await _service.ReadSystemHealthEventXmlAsync(server, start, end, type);
            Assert.Equal(expected.Order(StringComparer.Ordinal), actual.Order(StringComparer.Ordinal));
            var count = (await QueryAsync(LocalDataService.SystemHealthEventCountSql(types.Length), server, start, end, types)).Single();
            Assert.Equal((long)expected.Count, Convert.ToInt64(count));
        }

        /* The tools that keep one component lose nothing by leaving the others in the store, and stay newest first. */
        var all = await _service.ReadSystemHealthEventXmlAsync(server, start, end, Diagnostics);
        var memory = all.Select(SystemHealthParser.ParseMemoryConditions).Where(r => r is not null && SystemHealthSignificance.IsSignificant(r)).Select(r => r!.EventTime).ToList();
        var cpu = all.Select(SystemHealthParser.ParseCpuTasks).Where(r => r is not null && SystemHealthSignificance.IsSignificant(r)).Select(r => r!.EventTime).ToList();
        var io = all.SelectMany(SystemHealthParser.ParseIoIssues).Where(SystemHealthSignificance.IsSignificant).Select(r => r.EventTime).ToList();
        var system = all.Select(SystemHealthParser.ParseSystemHealth).Where(r => r is not null).Select(r => r!.EventTime).Reverse().ToList();
        Assert.Equal(memory.OrderDescending(), memory);
        Assert.Equal(memory, (await _service.GetMemoryConditionsAsync(server, fromDate: start, toDate: end)).Select(r => r.EventTime));
        Assert.Equal(cpu, (await _service.GetCpuTasksAsync(server, fromDate: start, toDate: end)).Select(r => r.EventTime));
        Assert.Equal(io, (await _service.GetIoIssuesAsync(server, fromDate: start, toDate: end)).Select(r => r.EventTime));
        Assert.Equal(system, (await _service.GetSystemHealthAsync(server, fromDate: start, toDate: end)).Select(r => r.EventTime));
        if (toHour - fromHour > 5)
        {
            Assert.NotEmpty(memory);
            Assert.NotEmpty(cpu);
            Assert.NotEmpty(io);
            Assert.NotEmpty(system);
        }
    }

    [Fact]
    public async Task TheReadAndTheCount_ScanTheArchiveOnce()
    {
        async Task<int> ArchiveScansAsync(string sql)
        {
            var plan = (string)(await QueryAsync("EXPLAIN " + sql, 1, Base, Base.AddHours(9), [Diagnostics])).Single();
            return plan.Split("READ_PARQUET").Length - 1;
        }

        var onePass = await ArchiveScansAsync(
            "SELECT event_xml FROM v_system_health_events WHERE server_id = $1 AND event_time > $2 AND event_time <= $3 AND event_type = $4");
        Assert.NotEqual(0, onePass);
        Assert.Equal(2 * onePass, await ArchiveScansAsync($"SELECT event_xml FROM {TwoScans(1)} AS ev"));
        Assert.Equal(onePass, await ArchiveScansAsync(LocalDataService.SystemHealthEventXmlSql(1, filtered: false)));
        Assert.Equal(onePass, await ArchiveScansAsync(LocalDataService.SystemHealthEventCountSql(1)));
    }
}
