using DuckDB.NET.Data;
using PerformanceMonitor.Exporter;
using PerformanceMonitor.Common;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// Parses each real captured system_health fixture through the path the exporter uses and
/// checks the values against the fixture XML read by eye.
/// </summary>
public sealed class SystemHealthTests
{
    private static string FixturePath(string name) =>
        Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", name);

    private static string ReadFixture(string name) => File.ReadAllText(FixturePath(name));

    [Fact]
    public void SchedulerMonitor_parses_expected_fields()
    {
        var xml = ReadFixture("scheduler_monitor.xml");

        var record = SchedulerMonitorParser.Parse(xml);

        Assert.NotNull(record);
        Assert.Equal(0L, record!.RecordId);
        Assert.Equal(10L, record.ProcessUtilization);
        Assert.Equal(88L, record.SystemIdle);
        Assert.Equal(100L, record.MemoryUtilization);
        Assert.Equal(249218750L, record.UserModeTime);
        Assert.Equal(1875000L, record.KernelModeTime);
        Assert.Equal(194L, record.PageFaults);
        Assert.Equal(61440L, record.WorkingSetDelta);
    }

    [Fact]
    public void System_component_parses_expected_fields()
    {
        var xml = ReadFixture("system.xml");

        var record = SystemHealthParser.ParseSystemHealth(xml);

        Assert.NotNull(record);
        Assert.Equal("CLEAN", record!.State);
        Assert.Equal(3377L, record.SpinlockBackoffs);
        Assert.Equal("none", record.SickSpinlockType);
        Assert.Equal(316276L, record.PageFaults);
        Assert.Equal(14L, record.SystemCpuUtilization);
        Assert.Equal(13L, record.SqlCpuUtilization);
        Assert.Equal(0L, record.BadPagesDetected);
    }

    [Fact]
    public void Resource_component_parses_expected_memory_numbers()
    {
        var xml = ReadFixture("resource.xml");

        var record = SystemHealthParser.ParseMemoryConditions(xml);

        Assert.NotNull(record);
        Assert.Equal("RESOURCE_MEMPHYSICAL_HIGH", record!.LastNotification);
        // 14050582528 and 656928768 bytes / 1024^3.
        Assert.Equal(13.09m, record.AvailablePhysicalMemoryGb);
        Assert.Equal(0.61m, record.WorkingSetGb);
        Assert.Equal(100L, record.PercentOfCommittedMemoryInWs);
        Assert.Equal(562165862L, record.PageFaults);
        Assert.Equal(1L, record.SystemPhysicalMemoryHigh);
        Assert.Equal(0L, record.SystemPhysicalMemoryLow);
    }

    [Fact]
    public void QueryProcessing_component_parses_expected_fields()
    {
        var xml = ReadFixture("query_processing.xml");

        var record = SystemHealthParser.ParseCpuTasks(xml);

        Assert.NotNull(record);
        Assert.Equal(512L, record!.MaxWorkers);
        Assert.Equal(119L, record.WorkersCreated);
        Assert.Equal(48L, record.WorkersIdle);
        Assert.Equal(6021L, record.TasksCompletedWithinInterval);
        Assert.Equal(0L, record.PendingTasks);
        Assert.False(record.HasUnresolvableDeadlockOccurred);
        Assert.False(record.HasDeadlockedSchedulersOccurred);
        Assert.False(record.DidBlockingOccur);
    }

    [Fact]
    public void IoSubsystem_component_parses_to_empty_list_when_no_pending_requests()
    {
        var xml = ReadFixture("io_subsystem.xml");

        var records = SystemHealthParser.ParseIoIssues(xml);

        // The fixture's <longestPendingRequests/> is empty, so sp_HealthParser's WHERE
        // duration IS NOT NULL filter leaves nothing to fan out.
        Assert.Empty(records);
    }

    [Fact]
    public void IoSubsystem_counters_are_read_from_every_event()
    {
        var counters = IoSubsystemParser.Parse(ReadFixture("io_subsystem.xml"));

        Assert.NotNull(counters);
        Assert.Equal(0, counters.IoLatchTimeouts);
        Assert.Equal(0, counters.IntervalLongIos);
        Assert.Equal(0, counters.TotalLongIos);
        Assert.False(string.IsNullOrEmpty(counters.State));
    }

    [Fact]
    public void IoSubsystem_counters_are_null_for_other_components_and_garbage()
    {
        Assert.Null(IoSubsystemParser.Parse(ReadFixture("system.xml")));
        Assert.Null(IoSubsystemParser.Parse("<event name=\"broken\"><data"));
        Assert.Null(IoSubsystemParser.Parse(null));
    }

    [Fact]
    public void ErrorReported_parses_error_number_severity_and_message()
    {
        var xml = ReadFixture("error_reported.xml");

        var record = SystemHealthParser.ParseSevereError(xml);

        Assert.NotNull(record);
        Assert.Equal(17810, record!.ErrorNumber);
        Assert.Equal(20, record.Severity);
        Assert.Equal(2, record.State);
        Assert.Contains("dedicated administrator connection", record.Message);
    }

    [Fact]
    public void Unparseable_xml_returns_null_for_every_parser()
    {
        const string garbage = "<event name=\"error_reported\"";

        Assert.Null(SchedulerMonitorParser.Parse(garbage));
        Assert.Null(SystemHealthParser.ParseSevereError(garbage));
        Assert.Null(SystemHealthParser.ParseSystemHealth(garbage));
        Assert.Null(SystemHealthParser.ParseMemoryConditions(garbage));
        Assert.Null(SystemHealthParser.ParseCpuTasks(garbage));
        Assert.Empty(SystemHealthParser.ParseIoIssues(garbage));
    }

    [Fact]
    public void SystemHealthTables_are_all_selectable_via_ExportOptions()
    {
        Assert.All(SystemHealthTables.All, table => Assert.Contains(table, ExportOptions.AllTables));
    }

    // ---- Size cap, NUL stripping and the <event> wrapper (#1129) ----

    private static string PadPastTheCap(string xml)
    {
        // A comment is ignored by every parser but counts toward MaxCharactersInDocument.
        var padding = new string('x', (int)SystemHealthXml.MaxCharactersInDocument + 1);
        var firstTagEnd = xml.IndexOf('>');
        return xml.Insert(firstTagEnd + 1, "<!--" + padding + "-->");
    }

    [Fact]
    public void An_event_document_over_the_cap_is_unparseable_to_every_parser_and_does_not_throw()
    {
        Assert.Null(SchedulerMonitorParser.Parse(PadPastTheCap(ReadFixture("scheduler_monitor.xml"))));
        Assert.Null(IoSubsystemParser.Parse(PadPastTheCap(ReadFixture("io_subsystem.xml"))));
    }

    [Fact]
    public async Task An_event_document_over_the_cap_is_counted_as_missing_and_not_exported()
    {
        await ExportAsync(
            [
                (SystemHealthParser.SpServerDiagnosticsEvent, PadPastTheCap(ReadFixture("system.xml"))),
                (SystemHealthParser.ErrorReportedEvent, PadPastTheCap(ReadFixture("error_reported.xml"))),
            ],
            [SystemHealthTables.System, SystemHealthTables.Errors],
            (entries, _, _) => Assert.All(entries, e => Assert.Equal((0L, 1L), (e.RowCount, e.MissingContentCount))));
    }

    // ---- The rows that reach the Parquet files (#14528) ----

    private static readonly DateTime From = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private static async IAsyncEnumerable<StoredSystemHealthEvent> Stored((string? Type, string? Xml)[] events)
    {
        foreach (var (type, xml) in events)
        {
            await Task.Yield();
            yield return new StoredSystemHealthEvent("sql1", From.AddMinutes(1), From, type, xml);
        }
    }

    /// <summary>Exports <paramref name="events"/> to a new folder and hands <paramref name="check"/> the entries, the folder and the log.</summary>
    private static async Task ExportAsync(
        (string? Type, string? Xml)[] events, string[] tables, Action<List<ManifestTableEntry>, string, string> check)
    {
        var outDir = Directory.CreateTempSubdirectory("sh-export-").FullName;
        try
        {
            var options = new ExportOptions { Store = "s", FromUtc = From, ToUtc = From.AddHours(1), OutDir = outDir, Tables = tables };
            var log = new StringWriter();
            var entries = await SystemHealthExporter.ExportEventsAsync(Stored(events), options, tables, log, TestContext.Current.CancellationToken);
            check(entries, outDir, log.ToString());
        }
        finally
        {
            Directory.Delete(outDir, recursive: true);
        }
    }

    private static string ParquetPath(string outDir, string table) =>
        OutputPaths.ParquetFilePath(outDir, "s", table, From, From.AddHours(1)).Replace('\\', '/');

    private static List<object?[]> Query(string sql)
    {
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        var rows = new List<object?[]>();
        while (reader.Read())
        {
            rows.Add([.. Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? null : reader.GetValue(i))]);
        }

        return rows;
    }

    private static string MemoryEvent(long availableBytes) =>
        "<event name=\"sp_server_diagnostics_component_result\" timestamp=\"2026-12-01T00:00:00Z\"><data name=\"data\"><value>" +
        "<resource lastNotification=\"RESOURCE_MEMPHYSICAL_LOW\"><memoryReport name=\"Process/System Counts\">" +
        $"<entry description=\"Available Physical Memory\" value=\"{availableBytes}\"/></memoryReport></resource></value></data></event>";

    [Fact]
    public async Task Half_a_gigabyte_free_exports_half_and_reads_together_with_a_version_1_file_in_either_order()
    {
        await ExportAsync(
            [(SystemHealthParser.SpServerDiagnosticsEvent, MemoryEvent(536_870_912))],
            [SystemHealthTables.Memory],
            (_, outDir, _) =>
            {
                var current = ParquetPath(outDir, SystemHealthTables.Memory);
                var older = Path.Combine(outDir, "older.parquet").Replace('\\', '/');
                Query($"COPY (SELECT 's' AS source_store, 13::BIGINT AS available_physical_memory_gb) TO '{older}' (FORMAT parquet)");

                Assert.Equal(0.5, Assert.Single(Query($"SELECT available_physical_memory_gb FROM read_parquet('{current}')"))[0]);
                foreach (var files in new[] { $"'{older}', '{current}'", $"'{current}', '{older}'" })
                {
                    var rows = Query($"SELECT available_physical_memory_gb FROM read_parquet([{files}], union_by_name = true) ORDER BY 1");
                    Assert.Equal([0.5, 13.0], rows.Select(r => r[0]));
                }
            });
    }

    [Theory]
    [InlineData(SystemHealthParser.DeadlockedSchedulersEvent, "deadlocked schedulers")]
    [InlineData(SystemHealthParser.NonYieldingSchedulerEvent, "non-yielding scheduler")]
    [InlineData(SystemHealthParser.NonYieldingIocpEvent, "non-yielding IOCP listener")]
    [InlineData(SystemHealthParser.NonYieldingResourceMonitorEvent, "non-yielding resource monitor")]
    [InlineData(SystemHealthParser.StalledDispatcherEvent, "stalled dispatcher")]
    public async Task A_scheduler_problem_event_is_exported_beside_the_utilization_samples(string eventType, string problem)
    {
        var xml = $"<event name=\"{eventType}\" timestamp=\"2026-12-01T00:00:00Z\"><data name=\"id\"><value>7</value></data>" +
            "<data name=\"opcode\"><value>0</value><text>Begin</text></data><data name=\"node_id\"><value>1</value></data>" +
            "<data name=\"scheduler\"><value>0x1F</value></data><data name=\"worker_utilization\"><value>42</value></data>" +
            "<data name=\"process_utilization\"><value>10</value></data>" +
            "<data name=\"user_mode_time\"><value>18446744073709551606</value></data></event>";

        await ExportAsync(
            [(SystemHealthParser.SchedulerMonitorEvent, ReadFixture("scheduler_monitor.xml")), (eventType, xml)],
            [SystemHealthTables.Cpu],
            (_, outDir, log) =>
            {
                var rows = Query(
                    "SELECT record_id, process_utilization, user_mode_time, problem, opcode, node_id, scheduler, worker_utilization " +
                    $"FROM read_parquet('{ParquetPath(outDir, SystemHealthTables.Cpu)}') ORDER BY record_id");
                Assert.Equal(2, rows.Count);
                Assert.Equal([0L, 10L, 249218750L, null, null, null, null, null], rows[0]);
                Assert.Equal([7L, 10L, -10L, problem, "Begin", 1, "0x1F", 42], rows[1]);
                Assert.Equal("", log);
            });
    }

    [Fact]
    public async Task Every_reported_error_is_exported_whatever_its_severity_or_number()
    {
        static string Error(int number, int severity) =>
            "<event name=\"error_reported\" timestamp=\"2026-12-01T00:00:00Z\">" +
            $"<data name=\"error_number\"><value>{number}</value></data><data name=\"severity\"><value>{severity}</value></data></event>";

        await ExportAsync(
            [(SystemHealthParser.ErrorReportedEvent, Error(5000, 10)), (SystemHealthParser.ErrorReportedEvent, Error(17830, 20))],
            [SystemHealthTables.Errors],
            (_, outDir, _) =>
            {
                var rows = Query($"SELECT error_number, severity FROM read_parquet('{ParquetPath(outDir, SystemHealthTables.Errors)}') ORDER BY 1");
                Assert.Equal([5000, 10, 17830, 20], rows.SelectMany(r => r));
            });
    }

    [Fact]
    public async Task An_event_type_with_no_table_is_counted_and_logged()
    {
        await ExportAsync(
            [("a_new_event", "<event/>"), ("a_new_event", "<event/>"), (SystemHealthParser.ErrorReportedEvent, ReadFixture("error_reported.xml"))],
            [SystemHealthTables.Errors],
            (entries, _, log) =>
            {
                Assert.Equal(1L, Assert.Single(entries).RowCount);
                var line = Assert.Single(log.Split('\n', StringSplitOptions.RemoveEmptyEntries));
                Assert.Contains("a_new_event", line);
                Assert.Contains("2 ", line);
            });
    }

    [Fact]
    public void A_large_document_under_the_cap_still_parses()
    {
        var xml = ReadFixture("scheduler_monitor.xml");
        var padded = xml.Insert(xml.IndexOf('>') + 1, "<!--" + new string('x', 2_000_000) + "-->");

        Assert.NotNull(SchedulerMonitorParser.Parse(padded));
    }

    [Fact]
    public void IoSubsystem_counters_read_the_state_of_an_event_wrapped_in_another_element()
    {
        var wrapped = "<events>" + ReadFixture("io_subsystem.xml") + "</events>";

        var counters = IoSubsystemParser.Parse(wrapped);

        Assert.NotNull(counters);
        Assert.Equal("CLEAN", counters!.State);
    }

    [Fact]
    public void AppendText_writes_a_parsed_string_without_NUL_and_null_as_NULL()
    {
        // &#x00; decodes to NUL when CheckCharacters is off, as the system_health readers have it.
        var xml = ReadFixture("io_subsystem.xml").Replace("<text>CLEAN</text>", "<text>CL&#x00;EAN</text>");
        var counters = IoSubsystemParser.Parse(xml);
        Assert.Equal("CL\0EAN", counters!.State);

        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using (var create = connection.CreateCommand())
        {
            create.CommandText = "CREATE TABLE t (s VARCHAR)";
            create.ExecuteNonQuery();
        }

        using (var appender = connection.CreateAppender("t"))
        {
            var row = appender.CreateRow();
            SystemHealthExporter.AppendText(row, counters.State);
            row.EndRow();
            row = appender.CreateRow();
            SystemHealthExporter.AppendText(row, null);
            row.EndRow();
        }

        using var read = connection.CreateCommand();
        read.CommandText = "SELECT count(*) FILTER (WHERE s = 'CLEAN'), count(*) FILTER (WHERE s IS NULL), count(*) FILTER (WHERE s LIKE '%' || chr(0) || '%') FROM t";
        using var reader = read.ExecuteReader();
        Assert.True(reader.Read());
        Assert.Equal(1L, reader.GetInt64(0));
        Assert.Equal(1L, reader.GetInt64(1));
        Assert.Equal(0L, reader.GetInt64(2));
    }
}
