using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10999: an existing install kept a saved server_config of 0 (on-load only) because nothing moved a saved default to a new
/// one. A schedule file with no schedule_version, or one below 2, is moved once on load and saved at version 2. A file already
/// at version 2 is never moved again, so an operator who sets 0 afterwards keeps it.
/// </summary>
public sealed class SavedScheduleVersionTests : IDisposable
{
    private const string OverrideServer = "srv-override";

    private readonly string _dir = Directory.CreateTempSubdirectory("pm-lite-schedule-version-tests-").FullName;
    private readonly CapturingLogger _log = new();

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private string ScheduleFile => Path.Combine(_dir, "collection_schedule.json");

    private sealed class CapturingLogger : ILogger<ScheduleManager>
    {
        public List<(LogLevel Level, string Message)> Lines { get; } = [];
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Lines.Add((logLevel, formatter(state, exception)));
    }

    private static string Row(string name, int frequency, bool enabled = true) =>
        $$"""{ "name": "{{name}}", "enabled": {{(enabled ? "true" : "false")}}, "frequency_minutes": {{frequency}}, "retention_days": 30 }""";

    /// <summary>A saved v2 file with the given server_config in the default schedule and in one server override.</summary>
    private void WriteFile(int? scheduleVersion, int defaultFrequency, int overrideFrequency, bool enabled = true)
    {
        var version = scheduleVersion is { } v ? $"\"schedule_version\": {v}, " : "";
        File.WriteAllText(ScheduleFile,
            $$"""
            { "version": 2, {{version}}"default_schedule": [ {{Row("server_config", defaultFrequency, enabled)}}, {{Row("database_config", 0)}} ],
              "server_overrides": { "{{OverrideServer}}": { "collectors": [ {{Row("server_config", overrideFrequency, enabled)}} ] } } }
            """);
    }

    private ScheduleManager Load() => new(_dir, _log);

    private static int ServerConfig(IEnumerable<CollectorSchedule> rows) => rows.First(r => r.Name == "server_config").FrequencyMinutes;

    private int SavedScheduleVersion()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(ScheduleFile));
        return doc.RootElement.GetProperty("schedule_version").GetInt32();
    }

    [Fact]
    public void AFileWithNoScheduleVersion_MovesServerConfigFromZeroToHourly_AndIsSavedAtVersion2()
    {
        WriteFile(scheduleVersion: null, defaultFrequency: 0, overrideFrequency: 15);

        var manager = Load();

        Assert.Equal(60, ServerConfig(manager.GetDefaultSchedule()));
        Assert.Equal(2, SavedScheduleVersion());
        Assert.Equal(60, ServerConfig(Load().GetDefaultSchedule()));
    }

    [Fact]
    public void AFileBelowVersion2_IsMovedToo()
    {
        WriteFile(scheduleVersion: 1, defaultFrequency: 0, overrideFrequency: 15);

        Assert.Equal(60, ServerConfig(Load().GetDefaultSchedule()));
    }

    [Fact]
    public void APerServerOverrideAtZero_MovesToHourlyToo()
    {
        WriteFile(scheduleVersion: null, defaultFrequency: 15, overrideFrequency: 0);

        var manager = Load();

        Assert.Equal(60, ServerConfig(manager.GetSchedulesForServer(OverrideServer)));
        Assert.Equal(15, ServerConfig(manager.GetDefaultSchedule()));
    }

    [Fact]
    public void AVersion2File_WithServerConfigAtZero_StaysAtZero()
    {
        WriteFile(scheduleVersion: 2, defaultFrequency: 0, overrideFrequency: 0);

        var manager = Load();

        Assert.Equal(0, ServerConfig(manager.GetDefaultSchedule()));
        Assert.Equal(0, ServerConfig(manager.GetSchedulesForServer(OverrideServer)));
        Assert.DoesNotContain(_log.Lines, l => l.Message.Contains("#10999", StringComparison.Ordinal));
    }

    [Fact]
    public void AnOperatorValue_SurvivesTheMove()
    {
        WriteFile(scheduleVersion: null, defaultFrequency: 15, overrideFrequency: 1440);

        var manager = Load();

        Assert.Equal(15, ServerConfig(manager.GetDefaultSchedule()));
        Assert.Equal(1440, ServerConfig(manager.GetSchedulesForServer(OverrideServer)));
    }

    [Fact]
    public void ADisabledServerConfig_StaysDisabled_AtHourly()
    {
        WriteFile(scheduleVersion: null, defaultFrequency: 0, overrideFrequency: 0, enabled: false);

        var manager = Load();

        var row = manager.GetDefaultSchedule().First(r => r.Name == "server_config");
        Assert.False(row.Enabled);
        Assert.Equal(60, row.FrequencyMinutes);
    }

    [Fact]
    public void TheMove_LeavesEveryOtherCollectorAlone()
    {
        WriteFile(scheduleVersion: null, defaultFrequency: 0, overrideFrequency: 0);

        var manager = Load();

        Assert.Equal(0, manager.GetDefaultSchedule().First(r => r.Name == "database_config").FrequencyMinutes);
    }

    [Fact]
    public void TheMove_IsLoggedOnceAtInformation_NamingTheCollectorAndBothValues()
    {
        WriteFile(scheduleVersion: null, defaultFrequency: 0, overrideFrequency: 15);

        Load();
        Load();

        var moved = _log.Lines.Where(l => l.Message.Contains("#10999", StringComparison.Ordinal)).ToList();
        var line = Assert.Single(moved);
        Assert.Equal(LogLevel.Information, line.Level);
        Assert.Contains("server_config", line.Message, StringComparison.Ordinal);
        Assert.Contains("from 0 to 60", line.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AnOperatorWhoSetsZeroAfterTheMove_KeepsZeroOnTheNextLoad()
    {
        WriteFile(scheduleVersion: null, defaultFrequency: 0, overrideFrequency: 15);
        var manager = Load();
        var row = manager.GetDefaultSchedule().First(r => r.Name == "server_config");
        manager.UpdateSchedule("server_config", row.Enabled, 0, row.RetentionDays);

        Assert.Equal(0, ServerConfig(Load().GetDefaultSchedule()));
    }

    /// <summary>A saved v2 file below version 2 whose default server_config row is the given JSON, with the override at 1440.</summary>
    private void WriteFileWithDefaultRow(string defaultServerConfigRow) =>
        File.WriteAllText(ScheduleFile,
            $$"""
            { "version": 2, "default_schedule": [ {{defaultServerConfigRow}}, {{Row("database_config", 0)}} ],
              "server_overrides": { "{{OverrideServer}}": { "collectors": [ {{Row("server_config", 1440)}} ] } } }
            """);

    [Fact]
    public void ASaveThatFailsDuringTheMove_StillLoadsTheFilesOverrides_Moved_AndDoesNotFallBack()
    {
        WriteFile(scheduleVersion: null, defaultFrequency: 0, overrideFrequency: 1440);
        File.SetAttributes(ScheduleFile, FileAttributes.ReadOnly);
        try
        {
            var manager = Load();

            Assert.Equal(60, ServerConfig(manager.GetDefaultSchedule()));
            Assert.Equal(1440, ServerConfig(manager.GetSchedulesForServer(OverrideServer)));
            Assert.Contains(_log.Lines, l => l.Level == LogLevel.Warning && l.Message.Contains("#10999", StringComparison.Ordinal));
            /* The file was not written, so it is still below version 2 and the next load moves it again. */
            using var doc = JsonDocument.Parse(File.ReadAllText(ScheduleFile));
            Assert.False(doc.RootElement.TryGetProperty("schedule_version", out _));
        }
        finally
        {
            File.SetAttributes(ScheduleFile, FileAttributes.Normal);
        }

        Assert.Equal(60, ServerConfig(Load().GetDefaultSchedule()));
        Assert.Equal(2, SavedScheduleVersion());
    }

    [Fact]
    public void AServerConfigAtZeroWithAValidRunTime_IsNotMoved_AndKeepsItsRunTime()
    {
        WriteFileWithDefaultRow("""{ "name": "server_config", "enabled": true, "frequency_minutes": 0, "retention_days": 30, "run_at": "02:00" }""");

        var manager = Load();

        var row = manager.GetDefaultSchedule().First(r => r.Name == "server_config");
        Assert.Equal(0, row.FrequencyMinutes);
        Assert.Equal("02:00", row.RunAt);
        manager.UpdateSchedule("server_config", retentionDays: 10);
        Assert.Equal("02:00", manager.GetDefaultSchedule().First(r => r.Name == "server_config").RunAt);
    }

    [Fact]
    public void AServerConfigAtZeroWithNoRunTime_StillMoves_WhileTheOverrideKeepsItsOwnValue()
    {
        WriteFileWithDefaultRow("""{ "name": "server_config", "enabled": true, "frequency_minutes": 0, "retention_days": 30 }""");

        var manager = Load();

        Assert.Equal(60, ServerConfig(manager.GetDefaultSchedule()));
        Assert.Equal(1440, ServerConfig(manager.GetSchedulesForServer(OverrideServer)));
    }

    [Fact]
    public void TheOldStockDescription_MovesToTheNewStockText()
    {
        WriteFileWithDefaultRow("""{ "name": "server_config", "enabled": true, "frequency_minutes": 0, "retention_days": 30, "description": "Server configuration (on-load only)" }""");

        var row = Load().GetDefaultSchedule().First(r => r.Name == "server_config");

        Assert.Equal(60, row.FrequencyMinutes);
        Assert.Equal("Server configuration (at connect and hourly)", row.Description);
    }

    [Fact]
    public void AnOperatorsOwnDescription_IsLeftAlone_ByTheMove()
    {
        WriteFileWithDefaultRow("""{ "name": "server_config", "enabled": true, "frequency_minutes": 0, "retention_days": 30, "description": "Settings, checked by the DBA" }""");

        var row = Load().GetDefaultSchedule().First(r => r.Name == "server_config");

        Assert.Equal(60, row.FrequencyMinutes);
        Assert.Equal("Settings, checked by the DBA", row.Description);
    }
}
