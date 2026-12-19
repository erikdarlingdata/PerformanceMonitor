/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12096, #12097: WAL archiving health and the disk PostgreSQL itself uses, without a store.</summary>
public sealed class PgDiskUsageTests
{
    private static readonly DateTime s_now = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    private static DarlingPgDiskUsageReader.PgDiskUsageRow Row(
        DateTime at, string? mode = "on", long? failed = 0, long? ready = 0, DateTime? reset = null, bool statusReadable = true,
        long? wal = 100, bool walReadable = true, bool? loggingCollector = true) =>
        new(at, mode, 10, failed, at.AddMinutes(-1), "000000010000000000000001", at.AddMinutes(-30), reset, ready, statusReadable,
            wal, 6, walReadable, 0, 0, true, 5, 1, true, loggingCollector, "[{\"name\":\"pg_default\",\"bytes\":1000}]", true);

    [Fact]
    public void Failures_AreTheDifferenceBetweenTwoSnapshots_AndUnstatedAcrossAReset()
    {
        var earlier = Row(s_now.AddMinutes(-5), failed: 3);
        Assert.Equal(4, DarlingPgDiskUsageReader.FailuresBetween(earlier, Row(s_now, failed: 7)));
        Assert.Null(DarlingPgDiskUsageReader.FailuresBetween(null, Row(s_now, failed: 7)));
        Assert.Null(DarlingPgDiskUsageReader.FailuresBetween(earlier, Row(s_now, failed: 7, reset: s_now.AddMinutes(-1))));
        Assert.Null(DarlingPgDiskUsageReader.FailuresBetween(earlier, Row(s_now, failed: 1)));
    }

    [Fact]
    public void TheAlertJudgesTheNewestTwoSnapshots_AndIgnoresAServerThatDoesNotArchive()
    {
        var grade = DarlingPostgresAlertReadAdapter.GradeArchiver(new[] { Row(s_now.AddMinutes(-5), failed: 3, ready: 4), Row(s_now, failed: 5, ready: 4) });
        Assert.NotNull(grade);
        Assert.Equal(2, grade!.FailuresSinceLast);
        Assert.Equal(4, grade.ReadyFiles);

        Assert.Null(DarlingPostgresAlertReadAdapter.GradeArchiver(new[] { Row(s_now, mode: "off", failed: 9, ready: 500) }));
        Assert.Null(DarlingPostgresAlertReadAdapter.GradeArchiver(Array.Empty<DarlingPgDiskUsageReader.PgDiskUsageRow>()));
    }

    [Fact]
    public void TheAlert_FiresOnFailuresOrABacklog_AndIsCriticalOnlyForBoth()
    {
        Assert.Null(PostgresAlertEvaluator.EvaluateArchiver(null));
        Assert.Null(PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(0, 99, null, null, null)));

        var failing = PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(2, 3, "000000010000000000000009", s_now, null));
        Assert.Equal(AlertSeverityLevel.Warning, failing!.Severity);
        Assert.Equal(PostgresAlertEvaluator.WalArchivingMetric, failing.MetricName);

        var backlog = PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(0, PostgresAlertEvaluator.ArchiveBacklogReadyFiles, null, null, null));
        Assert.Equal(AlertSeverityLevel.Warning, backlog!.Severity);

        var both = PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(1, 500, null, null, null));
        Assert.Equal(AlertSeverityLevel.Critical, both!.Severity);

        var unreadableBacklog = PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(1, null, null, null, null));
        Assert.Equal(AlertSeverityLevel.Warning, unreadableBacklog!.Severity);
    }

    [Fact]
    public void Archiving_SaysOffWhenArchiveModeIsOff_AndNamesTheGrantWhenTheBacklogIsUnreadable()
    {
        var off = JsonSerializer.Serialize(DarlingMcpPgDiskUsageTools.Archiving(Row(s_now, mode: "off"), null));
        Assert.Contains("\"status\":\"off\"", off, StringComparison.Ordinal);

        var blind = JsonSerializer.Serialize(DarlingMcpPgDiskUsageTools.Archiving(Row(s_now, ready: null, statusReadable: false), Row(s_now.AddMinutes(-5))));
        Assert.Contains("\"backlog_status\":\"precondition\"", blind, StringComparison.Ordinal);
        Assert.Contains("GRANT pg_monitor", blind, StringComparison.Ordinal);
        Assert.Contains("\"ready_files\":null", blind, StringComparison.Ordinal);
    }

    [Fact]
    public void Disk_MeasuresWalGrowth_NeverInventsFreeSpace_AndSaysWhyTheLogDirectoryIsAbsent()
    {
        var oldest = Row(s_now.AddHours(-24), wal: 100);
        var newest = Row(s_now, wal: 700, loggingCollector: false);
        var disk = JsonSerializer.Serialize(DarlingMcpPgDiskUsageTools.Disk(newest, oldest, 24));
        using var json = JsonDocument.Parse(disk);
        var wal = json.RootElement.GetProperty("wal");
        Assert.Equal(600, wal.GetProperty("growth_bytes").GetInt64());
        Assert.Equal("not_collected", json.RootElement.GetProperty("free_space").GetProperty("status").GetString());
        Assert.Equal("not_collected", json.RootElement.GetProperty("log").GetProperty("status").GetString());

        var unreadable = JsonSerializer.Serialize(DarlingMcpPgDiskUsageTools.Disk(Row(s_now, wal: null, walReadable: false), oldest, 24));
        Assert.Contains("\"status\":\"precondition\"", unreadable, StringComparison.Ordinal);
        Assert.Contains("pg_ls_waldir", unreadable, StringComparison.Ordinal);
    }
}

/// <summary>#12096, #12097: the collector's one statement, run on a real server.</summary>
[Collection("live-postgres")]
public sealed class PgDiskUsageLiveTests
{
    [Fact]
    public async Task TheCollectorQuery_ReadsTheArchiverAndTheDirectories_InOneRow()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the disk usage live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await using var command = new NpgsqlCommand(PgDiskUsageCollector.QueryText, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = await PgDiskUsageCollector.Instance.ReadAsync(reader, null!, ct);

        var row = Assert.Single(rows);
        Assert.NotNull(row.ArchiveMode);
        if (row.WalReadable == true)
        {
            Assert.True(row.WalDirBytes > 0);
            Assert.True(row.WalDirFiles >= 1);
        }

        Assert.NotNull(row.Tablespaces);
        using var spaces = JsonDocument.Parse(row.Tablespaces!);
        Assert.True(spaces.RootElement.GetArrayLength() >= 2);
    }
}
