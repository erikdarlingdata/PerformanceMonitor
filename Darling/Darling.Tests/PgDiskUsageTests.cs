/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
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
            wal, 6, walReadable, 0, 0, true, 5, 1, true, loggingCollector, "[{\"name\":\"pg_default\",\"bytes\":1000}]", true, at.AddMinutes(-20));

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
        Assert.Equal(4, grade.PreviousReadyFiles);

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

        const int Line = PostgresAlertEvaluator.ArchiveBacklogReadyFiles;
        var backlog = PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(0, Line, null, null, null, null, Line));
        Assert.Equal(AlertSeverityLevel.Warning, backlog!.Severity);

        var both = PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(1, 500, null, null, null, null, 400));
        Assert.Equal(AlertSeverityLevel.Critical, both!.Severity);

        var unreadableBacklog = PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(1, null, null, null, null));
        Assert.Equal(AlertSeverityLevel.Warning, unreadableBacklog!.Severity);
    }

    /// <summary>#12096: a write burst that piles <c>.ready</c> files up and drains by the next snapshot is not an outage, so a backlog pages only when the snapshot before it was at the line too.</summary>
    [Fact]
    public void ABacklog_PagesOnlyWhenItHoldsOnTwoSnapshots_AndAFailureStillPagesOnItsOwn()
    {
        const int Line = PostgresAlertEvaluator.ArchiveBacklogReadyFiles;

        /* One snapshot at the line, the one before it quiet or unreadable or absent: a burst, no page. */
        Assert.Null(PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(0, 500, null, null, null, null, 5)));
        Assert.Null(PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(0, 500, null, null, null, null, Line - 1)));
        Assert.Null(PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(0, 500, null, null, null, null, null)));

        /* The earlier snapshot at the line and the newest below it: the backlog is draining, no page. */
        Assert.Null(PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(0, Line - 1, null, null, null, null, 500)));

        /* Two snapshots at the line: the backlog holds. */
        Assert.Equal(AlertSeverityLevel.Warning,
            PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(0, Line, null, null, null, null, Line))!.Severity);

        /* A failure pages as before, and a burst on top of it does not make it Critical until the backlog holds. */
        Assert.Equal(AlertSeverityLevel.Warning,
            PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(1, 500, null, null, null, null, 5))!.Severity);
        Assert.Equal(AlertSeverityLevel.Critical,
            PostgresAlertEvaluator.EvaluateArchiver(new PostgresArchiverAlertInfo(1, 500, null, null, null, null, Line))!.Severity);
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

    [Fact]
    public void Disk_SaysWhenTheTablespacesWereMeasured_AndWhenNoneIsStoredYet()
    {
        var measured = JsonSerializer.Serialize(DarlingMcpPgDiskUsageTools.Disk(Row(s_now), Row(s_now.AddHours(-1)), 24));
        using (var json = JsonDocument.Parse(measured))
        {
            var spaces = json.RootElement.GetProperty("tablespaces");
            Assert.Equal("observed", spaces.GetProperty("status").GetString());
            Assert.Equal(s_now.AddMinutes(-20), spaces.GetProperty("measured_at").GetDateTime().ToUniversalTime());
        }

        var none = Row(s_now) with { Tablespaces = null, TablespaceMeasuredAt = null };
        using var unmeasured = JsonDocument.Parse(JsonSerializer.Serialize(DarlingMcpPgDiskUsageTools.Disk(none, Row(s_now.AddHours(-1)), 24)));
        Assert.Equal("unavailable", unmeasured.RootElement.GetProperty("tablespaces").GetProperty("status").GetString());
    }

    [Fact]
    public async Task TheBaseBackupElement_RidesInTheTablespacesJson_AndTheTablespaceListSkipsIt()
    {
        var row = Assert.Single(await PgDiskUsageCollector.Instance.ReadAsync(MainStatementReader(true), Context(912_020, s_now), TestContext.Current.CancellationToken));
        Assert.NotNull(row.BaseBackup);

        /* A measured array gets the element appended, a login that may not size tablespaces gets an array of just the element. */
        var merged = PgDiskUsageCollector.WithBaseBackup("[{\"name\": \"pg_default\", \"bytes\": 1000}]", row.BaseBackup);
        Assert.Equal(PgBaseBackupSeen.Kind.Seen, PgBaseBackupSeen.Read(merged).Kind);
        Assert.Equal(PgBaseBackupSeen.Kind.Seen, PgBaseBackupSeen.Read(PgDiskUsageCollector.WithBaseBackup(null, row.BaseBackup)).Kind);
        Assert.Equal("[]", PgDiskUsageCollector.WithBaseBackup("[]", null));

        /* The disk read lists the tablespace and not the element. */
        var disk = Row(s_now) with { Tablespaces = merged };
        using var json = JsonDocument.Parse(JsonSerializer.Serialize(DarlingMcpPgDiskUsageTools.Disk(disk, Row(s_now.AddHours(-1)), 24)));
        var items = json.RootElement.GetProperty("tablespaces").GetProperty("items");
        Assert.Equal(1, items.GetArrayLength());
        Assert.Equal("pg_default", items[0].GetProperty("name").GetString());
    }

    /// <summary>#12190: a failed tablespace sizing leaves NULL, and the collector then stores an array of just the base-backup element. That must read as the unmeasured NULL, not as an empty measured list.</summary>
    [Fact]
    public void ABaseBackupElementAlone_ReadsAsUnmeasuredTablespaces_NotAsAnEmptyList()
    {
        var elementOnly = PgDiskUsageCollector.WithBaseBackup(null, "{\"base_backup\":{\"readable\":true,\"name\":\"0000000100000000000000F0.00000028.backup\",\"modified\":\"2026-12-01T11:00:00Z\"}}");
        var failedSizing = Row(s_now) with { Tablespaces = elementOnly, TablespaceMeasuredAt = null };
        using var unmeasured = JsonDocument.Parse(JsonSerializer.Serialize(DarlingMcpPgDiskUsageTools.Disk(failedSizing, Row(s_now.AddHours(-1)), 24)));
        Assert.Equal("unavailable", unmeasured.RootElement.GetProperty("tablespaces").GetProperty("status").GetString());

        var denied = Row(s_now) with { Tablespaces = elementOnly, TablespacesReadable = false, TablespaceMeasuredAt = null };
        using var precondition = JsonDocument.Parse(JsonSerializer.Serialize(DarlingMcpPgDiskUsageTools.Disk(denied, Row(s_now.AddHours(-1)), 24)));
        Assert.Equal("precondition", precondition.RootElement.GetProperty("tablespaces").GetProperty("status").GetString());
    }

    [Fact]
    public void TheServerConfigSection_SaysLowerBoundWhenSeen_NamesTheRoleWhenDenied_AndNeverStatesNoBackup()
    {
        string Node(string? tablespaces) => JsonSerializer.Serialize(PgBaseBackupSeenSection.Node(Row(s_now) with { Tablespaces = tablespaces }));

        var seen = Node("[{\"base_backup\":{\"readable\":true,\"name\":\"000000010000000000000003.00000028.backup\",\"modified\":\"2026-11-30T08:15:00Z\"}}]");
        Assert.Contains("\"status\":\"seen\"", seen, StringComparison.Ordinal);
        /* observed_at is the disk-usage row's own time (Row(s_now)), in the payload's UTC format, apart from the file's modified time. */
        Assert.Contains($"\"observed_at\":\"{McpHelpers.FormatUtcInstant(s_now)}\"", seen, StringComparison.Ordinal);
        Assert.DoesNotContain($"\"observed_at\":\"{McpHelpers.FormatUtcInstant(new DateTime(2026, 11, 30, 8, 15, 0, DateTimeKind.Utc))}\"", seen, StringComparison.Ordinal);
        Assert.Contains("A base backup was seen at 2026-11-30 08:15:00 UTC (lower bound)", seen, StringComparison.Ordinal);
        Assert.Contains("A missing file proves nothing", seen, StringComparison.Ordinal);

        var none = Node("[{\"base_backup\":{\"readable\":true,\"name\":null,\"modified\":null}}]");
        Assert.Contains("\"status\":\"none_seen\"", none, StringComparison.Ordinal);
        Assert.Contains("A missing file proves nothing", none, StringComparison.Ordinal);
        Assert.DoesNotContain("no backup exists", none, StringComparison.OrdinalIgnoreCase);

        /* The denied case is an unmeasured caveat that names the role, never "no backup". */
        var denied = Node("[{\"base_backup\":{\"readable\":false}}]");
        Assert.Contains("\"status\":\"precondition\"", denied, StringComparison.Ordinal);
        Assert.Contains("pg_monitor", denied, StringComparison.Ordinal);
        Assert.Contains("unmeasured", denied, StringComparison.Ordinal);

        /* A stored row from before the read has no element. */
        Assert.Contains("\"status\":\"not_collected_yet\"", Node("[{\"name\":\"pg_default\",\"bytes\":1000}]"), StringComparison.Ordinal);
        Assert.Contains("\"status\":\"not_collected_yet\"", Node(null), StringComparison.Ordinal);
        Assert.Null(PgBaseBackupSeenSection.Node(null));
    }

    [Fact]
    public void TheWalGrowthFact_CarriesTheBaseBackupSeen_AndTheAdviceStatesItAsALowerBound()
    {
        const string seen = "[{\"base_backup\":{\"readable\":true,\"name\":\"000000010000000000000003.00000028.backup\",\"modified\":\"2026-11-30T08:15:00Z\"}}]";
        var oldest = Row(s_now.AddHours(-24), wal: 100);
        var newest = Row(s_now, wal: 3L * 1024 * 1024 * 1024) with { Tablespaces = seen };
        var decision = Assert.IsType<PgTargetWalDirectoryGrowthFinding.Decision>(PgTargetWalDirectoryGrowthFinding.Decide(new[] { oldest, newest }));
        var fact = PgTargetWalDirectoryGrowthFinding.ToFact(decision, 912_021);
        Assert.Equal(new DateTimeOffset(2026, 11, 30, 8, 15, 0, TimeSpan.Zero).ToUnixTimeSeconds(), (long)fact.Metadata[PgTargetAdvice.WalBaseBackupSeenKey]);

        var advice = PgTargetAdvice.Compose(PgTargetFactKeys.WalDirectoryGrowth, new Dictionary<string, Fact> { [PgTargetFactKeys.WalDirectoryGrowth] = fact });
        Assert.Contains("(lower bound)", advice!.Investigation, StringComparison.Ordinal);

        /* No file, or a login that could not list pg_wal, adds nothing: the fact never says "no backup". */
        var denied = PgTargetWalDirectoryGrowthFinding.ToFact(decision with { Newest = newest with { Tablespaces = "[{\"base_backup\":{\"readable\":false}}]" } }, 912_021);
        Assert.False(denied.Metadata.ContainsKey(PgTargetAdvice.WalBaseBackupSeenKey));
    }

    private static CollectorContext Context(int serverId, DateTime at) => new()
    {
        CollectionTime = at,
        ServerId = serverId,
        ServerName = "pg-disk-usage-test",
        Deltas = new CollectorDeltaCalculator(),
        Target = new CollectorTargetInfo { PostgresMajorVersion = 17 },
    };

    /// <summary>The one row the main statement returns, in its column order, with the tablespace flag as given.</summary>
    private static System.Data.Common.DbDataReader MainStatementReader(bool tablespacesReadable)
    {
        var table = new DataTable();
        foreach (var (name, type) in new (string, Type)[]
        {
            ("archive_mode", typeof(string)), ("archived_count", typeof(long)), ("failed_count", typeof(long)), ("last_archived_time", typeof(DateTime)),
            ("last_failed_wal", typeof(string)), ("last_failed_time", typeof(DateTime)), ("archiver_stats_reset", typeof(DateTime)), ("archive_ready_files", typeof(long)),
            ("archive_status_readable", typeof(bool)), ("wal_dir_bytes", typeof(long)), ("wal_dir_files", typeof(long)), ("wal_readable", typeof(bool)),
            ("temp_dir_bytes", typeof(long)), ("temp_dir_files", typeof(long)), ("temp_readable", typeof(bool)), ("log_dir_bytes", typeof(long)),
            ("log_dir_files", typeof(long)), ("log_readable", typeof(bool)), ("logging_collector", typeof(bool)), ("tablespaces_readable", typeof(bool)),
            ("base_backup", typeof(string)),
        })
        {
            table.Columns.Add(name, type);
        }

        table.Rows.Add("on", 10L, 0L, s_now, null, null, null, 0L, true, 100L, 6L, true, 0L, 0L, true, DBNull.Value, DBNull.Value, false, false, tablespacesReadable, "{\"base_backup\": {\"readable\": true, \"name\": \"000000010000000000000003.00000028.backup\", \"modified\": \"2026-11-30T08:15:00Z\"}}");
        return table.CreateDataReader();
    }

    private static System.Data.Common.DbDataReader TablespaceStatementReader(string? json)
    {
        var table = new DataTable();
        table.Columns.Add("tablespaces", typeof(string));
        table.Rows.Add(json ?? (object)DBNull.Value);
        return table.CreateDataReader();
    }

    /// <summary>One collection the way the runner makes it: the main statement, then the tablespace statement when the collector asks for it. Counts the ones it asks for.</summary>
    private static async Task<(PgDiskUsageCollector.Row Row, bool Asked)> CollectAsync(int serverId, DateTime at, string measuredNow, bool readable = true)
    {
        var ct = TestContext.Current.CancellationToken;
        var collector = PgDiskUsageCollector.Instance;
        var context = Context(serverId, at);
        var rows = await collector.ReadAsync(MainStatementReader(readable), context, ct);
        var supplemental = collector.BuildSupplementalQuery(context);
        if (supplemental is not null)
        {
            Assert.Equal(PgDiskUsageCollector.TablespaceQueryText, supplemental.Text);
            await collector.ApplySupplementalAsync(rows, TablespaceStatementReader(readable ? measuredNow : null), context, ct);
        }

        return (Assert.Single(rows), supplemental is not null);
    }

    [Fact]
    public async Task TheTablespaceStatement_RunsOncePerHourPerTarget_AndEveryRowInBetweenStillHasTheSizes()
    {
        const int server = 912_001;
        const string first = "[{\"name\":\"pg_default\",\"bytes\":1000}]";
        const string later = "[{\"name\":\"pg_default\",\"bytes\":2000}]";
        var t0 = s_now;

        var one = await CollectAsync(server, t0, first);
        Assert.True(one.Asked);
        Assert.Equal(first, one.Row.Tablespaces);
        Assert.Equal(t0, one.Row.TablespaceMeasuredAt);

        /* Within the hour: the statement is not sent, and the row still carries the sizes and the time they were measured. */
        foreach (var minutes in new[] { 5, 30, 59 })
        {
            var between = await CollectAsync(server, t0.AddMinutes(minutes), later);
            Assert.False(between.Asked);
            Assert.Equal(first, between.Row.Tablespaces);
            Assert.Equal(true, between.Row.TablespacesReadable);
            Assert.Equal(t0, between.Row.TablespaceMeasuredAt);
        }

        /* Another target has its own clock. */
        Assert.True((await CollectAsync(server + 1, t0.AddMinutes(5), first)).Asked);

        /* An hour on, it is sent again and the new sizes replace the old. */
        var again = await CollectAsync(server, t0.AddMinutes(60), later);
        Assert.True(again.Asked);
        Assert.Equal(later, again.Row.Tablespaces);
        Assert.Equal(t0.AddMinutes(60), again.Row.TablespaceMeasuredAt);
    }

    [Fact]
    public async Task ALoginThatMayNotSizeTablespaces_StoresNoSizes_AndAsksAgainOnEveryRun()
    {
        const int server = 912_003;
        var first = await CollectAsync(server, s_now, "[]", readable: false);
        var second = await CollectAsync(server, s_now.AddMinutes(5), "[]", readable: false);

        Assert.True(first.Asked);
        Assert.True(second.Asked);
        Assert.Null(second.Row.Tablespaces);
        Assert.Null(second.Row.TablespaceMeasuredAt);
        Assert.Equal(false, second.Row.TablespacesReadable);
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
        var context = new CollectorContext
        {
            CollectionTime = DateTime.UtcNow, ServerId = 912_010, ServerName = "pg-disk-usage-live", Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { PostgresMajorVersion = 17 },
        };
        var rows = await PgDiskUsageCollector.Instance.ReadAsync(reader, context, ct);
        await reader.CloseAsync();

        var supplemental = PgDiskUsageCollector.Instance.BuildSupplementalQuery(context);
        Assert.NotNull(supplemental);
        await using (var tablespaceCommand = new NpgsqlCommand(supplemental.Text, connection))
        await using (var tablespaceReader = await tablespaceCommand.ExecuteReaderAsync(ct))
        {
            await PgDiskUsageCollector.Instance.ApplySupplementalAsync(rows, tablespaceReader, context, ct);
        }

        var row = Assert.Single(rows);
        Assert.NotNull(row.ArchiveMode);
        if (row.WalReadable == true)
        {
            Assert.True(row.WalDirBytes > 0);
            Assert.True(row.WalDirFiles >= 1);
        }

        Assert.NotNull(row.Tablespaces);
        Assert.Equal(context.CollectionTime, row.TablespaceMeasuredAt);
        using var spaces = JsonDocument.Parse(row.Tablespaces!);
        Assert.True(spaces.RootElement.GetArrayLength() >= 2);
    }

    /// <summary>#12190: a real <c>.backup</c> history file, written by a backup start and stop on the server, is read back by name and time. The denied shape is pinned on the section itself, because a login without EXECUTE on pg_ls_waldir() fails the whole statement on the test server (42501).</summary>
    [Fact]
    public async Task TheCollectorQuery_ReadsTheNewestBackupHistoryFile()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the disk usage live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        async Task<string?> ScalarAsync(string sql)
        {
            await using var c = new NpgsqlCommand(sql, connection);
            return (await c.ExecuteScalarAsync(ct))?.ToString();
        }

        async Task<PgDiskUsageCollector.Row> CollectAsync(int serverId)
        {
            await using var command = new NpgsqlCommand(PgDiskUsageCollector.QueryText, connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var context = new CollectorContext
            {
                CollectionTime = DateTime.UtcNow, ServerId = serverId, ServerName = "pg-base-backup-live", Deltas = new CollectorDeltaCalculator(),
                Target = new CollectorTargetInfo { PostgresMajorVersion = 17 },
            };
            return Assert.Single(await PgDiskUsageCollector.Instance.ReadAsync(reader, context, ct));
        }

        /* pg_backup_stop does not leave a history file in pg_wal on the test server (PostgreSQL 18, no archiver), so the file is written the way pg_basebackup names it: the segment, the
           start offset and .backup. */
        var dataDirectory = await ScalarAsync("SHOW data_directory");
        Assert.False(string.IsNullOrEmpty(dataDirectory));
        /* The newer file by modification time sorts FIRST by name, and the two get different times that are set outright, so a read that sorted by name (or took the largest name)
           would name the older file. Both files are deleted at the end: pg_wal belongs to the whole cluster. */
        const string newerByTime = "0000000100000000000000F0.00000028.backup";
        const string newerByName = "0000000100000000000000F1.00000060.backup";
        var walDirectory = Path.Combine(dataDirectory!, "pg_wal");
        /* #12280: the files are given their times, and removed, by this process, so the test needs pg_wal on its own file system. It is skipped before the server writes anything, because a
           file COPY left in a pg_wal this process cannot reach would stay there for every later class on that cluster. */
        SkipUnlessThisProcessCanWriteTo(walDirectory, "the server's pg_wal");
        var newerTime = DateTime.UtcNow.AddMinutes(-5);
        var files = new[] { newerByTime, newerByName };
        try
        {
            foreach (var file in files)
            {
                await ScalarAsync($"COPY (SELECT 'START WAL LOCATION: 0/F0000028') TO '{walDirectory.Replace("'", "''", StringComparison.Ordinal)}/{file}'");
            }

            File.SetLastWriteTimeUtc(Path.Combine(walDirectory, newerByTime), newerTime);
            File.SetLastWriteTimeUtc(Path.Combine(walDirectory, newerByName), newerTime.AddHours(-1));

            var row = await CollectAsync(912_030);
            if (row.WalReadable != true)
            {
                Assert.Skip("The test login cannot list pg_wal.");
            }

            var seen = PgBaseBackupSeen.Read(PgDiskUsageCollector.WithBaseBackup(null, row.BaseBackup));
            Assert.Equal(PgBaseBackupSeen.Kind.Seen, seen.Kind);
            Assert.Equal(newerByTime, seen.FileName);
            Assert.True(Math.Abs((seen.ModifiedUtc!.Value - newerTime).TotalSeconds) < 2, $"modified {seen.ModifiedUtc:O}, set {newerTime:O}");
        }
        finally
        {
            foreach (var file in files)
            {
                File.Delete(Path.Combine(walDirectory, file));
            }
        }
    }

    /// <summary>
    /// #12186: a scratch server has only pg_default and pg_global, whose location is empty, so the collector's location arm never produced a key. This creates a real
    /// tablespace on a temp directory (the test user is the superuser initdb made, and the server runs as the same OS user) and asserts the item carries its location
    /// and the built-in ones carry none. A server that cannot create the tablespace skips the test with that reason.
    /// </summary>
    [Fact]
    public async Task TheTablespaceQuery_NamesTheLocationOfARealTablespace_AndNoneForTheBuiltInOnes()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the disk usage live tests.");
        /* On the Windows PostgreSQL the test cluster runs, a tablespace is a junction point that the server cannot stat: every size read of the cluster then fails with
           "could not stat file pg_tblspc/<oid>: Invalid argument", and the tablespace cannot be dropped, so it would break every later live class on that cluster. */
        Assert.SkipWhen(RuntimeInformation.IsOSPlatform(OSPlatform.Windows),
            "A tablespace on the Windows PostgreSQL cannot be stat'ed (pg_tblspc junction, Invalid argument) or dropped, and would break the shared test cluster. Runs where the server is not Windows.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        /* The directory sits beside the data directory, as the server names it: the server is surely on that volume, and a tablespace on another volume (a temp folder) was not sizeable on every host.
           #12284: the SERVER makes and removes it (COPY ... TO PROGRAM, the test login is a superuser), so the test needs no write access to the server's file system and runs where the server is a
           container, which is the Linux legs' store. The directory is made by the server's own OS user, as CREATE TABLESPACE requires. */
        var dataDirectory = (string)(await ScalarAsync(connection, "SELECT current_setting('data_directory')", ct))!;
        var parent = Path.GetDirectoryName(dataDirectory.TrimEnd('/', '\\'));
        Assert.SkipWhen(string.IsNullOrEmpty(parent), "The server's data directory has no parent this test can name, so it cannot make a tablespace directory for it.");

        /* A tablespace is cluster-wide: one a failed run left behind would break every later sizing read, so it goes first. */
        await DropTestTablespacesAsync(scratch.ConnectionString);

        var name = "pm12186_ts_" + Guid.NewGuid().ToString("N")[..8];
        var directory = parent!.Contains('\\', StringComparison.Ordinal) ? parent + "\\" + name : parent + "/" + name;
        var made = false;
        try
        {
            try
            {
                await RunOnServerAsync(connection, $"mkdir -m 700 {ShellQuote(directory)}", ct);
                made = true;
            }
            catch (PostgresException ex) when (ex.SqlState is "42501" or "0A000" or "38000")
            {
                /* 38000: the program ran and failed, for example a parent the server's OS user cannot write to, so the arm has no directory to read. */
                Assert.Skip($"The server cannot make the tablespace directory beside its data directory ({ex.SqlState}: {ex.MessageText}).");
            }

            try
            {
                await using var create = new NpgsqlCommand($"CREATE TABLESPACE {name} LOCATION '{directory.Replace("'", "''", StringComparison.Ordinal)}'", connection);
                await create.ExecuteNonQueryAsync(ct);
            }
            catch (PostgresException ex) when (ex.SqlState is "42501" or "58P01" or "58030" or "58P02" or "55000" or "0A000")
            {
                Assert.Skip($"This server cannot create a tablespace beside its data directory ({ex.SqlState}: {ex.MessageText}), so the location arm has nothing to read.");
            }

            var context = new CollectorContext
            {
                CollectionTime = DateTime.UtcNow, ServerId = 912_011, ServerName = "pg-disk-usage-live", Deltas = new CollectorDeltaCalculator(),
                Target = new CollectorTargetInfo { PostgresMajorVersion = 17 },
            };
            await using var command = new NpgsqlCommand(PgDiskUsageCollector.QueryText, connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var rows = await PgDiskUsageCollector.Instance.ReadAsync(reader, context, ct);
            await reader.CloseAsync();

            var supplemental = PgDiskUsageCollector.Instance.BuildSupplementalQuery(context);
            Assert.NotNull(supplemental);
            await using (var tablespaceCommand = new NpgsqlCommand(supplemental.Text, connection))
            await using (var tablespaceReader = await tablespaceCommand.ExecuteReaderAsync(ct))
            {
                await PgDiskUsageCollector.Instance.ApplySupplementalAsync(rows, tablespaceReader, context, ct);
            }

            var row = Assert.Single(rows);
            Assert.NotNull(row.Tablespaces);
            using var spaces = JsonDocument.Parse(row.Tablespaces!);
            var items = spaces.RootElement.EnumerateArray().ToList();

            var ours = Assert.Single(items, i => i.GetProperty("name").GetString() == name);
            Assert.True(ours.TryGetProperty("location", out var location));
            Assert.Equal(directory.Replace('\\', '/').TrimEnd('/'), location.GetString()!.Replace('\\', '/').TrimEnd('/'), ignoreCase: true);
            Assert.All(items.Where(i => i.GetProperty("name").GetString() is "pg_default" or "pg_global"), i => Assert.False(i.TryGetProperty("location", out _)));
        }
        finally
        {
            await DropTestTablespacesAsync(scratch.ConnectionString);
            if (made)
            {
                await using var cleanup = new NpgsqlConnection(scratch.ConnectionString);
                await cleanup.OpenAsync(CancellationToken.None);
                await RunOnServerAsync(cleanup, $"rm -rf {ShellQuote(directory)}", CancellationToken.None);
            }
        }
    }

    /// <summary>
    /// #12284: runs a shell command as the server's OS user, through <c>COPY ... TO PROGRAM</c>. The tablespace test makes and removes its directory this way, so it needs no access to the server's file system.
    /// </summary>
    private static async Task RunOnServerAsync(NpgsqlConnection connection, string shellCommand, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"COPY (SELECT 1) TO PROGRAM '{shellCommand.Replace("'", "''", StringComparison.Ordinal)}'", connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static string ShellQuote(string value) => "'" + value.Replace("'", "'\\''", StringComparison.Ordinal) + "'";

    /// <summary>
    /// #12280: skips the test, with the reason, when <paramref name="directory"/> is not a directory this process can create a file in. The history-file test puts a file in the server's pg_wal and sets its
    /// times from the test process, which holds when the server is a local process of the same user (the Windows test cluster) and not when the server is a container: there the path the
    /// server reports is inside the container, absent from the test host, or present and owned by another user. (The tablespace test does not use it: the server makes its directory, #12284.)
    /// </summary>
    private static void SkipUnlessThisProcessCanWriteTo(string directory, string what)
    {
        Assert.SkipWhen(!Directory.Exists(directory), $"{what} ('{directory}') is not on this test process's file system (the server runs in a container or on another host).");
        var probe = Path.Combine(directory, "pm12280_probe_" + Guid.NewGuid().ToString("N")[..8]);
        try
        {
            File.WriteAllBytes(probe, Array.Empty<byte>());
            File.Delete(probe);
        }
        catch (Exception ex) when (ex is UnauthorizedAccessException or IOException)
        {
            Assert.Skip($"{what} ('{directory}') cannot be written by this test process ({ex.GetType().Name}: {ex.Message}), so a file the server and this process share cannot be made there.");
        }
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }

    /// <summary>Drops this test's tablespaces on a connection of its own, since the one the test used may be gone after a failed read.</summary>
    private static async Task DropTestTablespacesAsync(string connectionString)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(CancellationToken.None);
        var names = new List<string>();
        await using (var list = new NpgsqlCommand("SELECT spcname FROM pg_catalog.pg_tablespace WHERE spcname LIKE 'pm12186\\_ts\\_%'", connection))
        await using (var reader = await list.ExecuteReaderAsync(CancellationToken.None))
        {
            while (await reader.ReadAsync(CancellationToken.None)) names.Add(reader.GetString(0));
        }

        foreach (var leftover in names)
        {
            await using var drop = new NpgsqlCommand($"DROP TABLESPACE IF EXISTS {leftover}", connection);
            await drop.ExecuteNonQueryAsync(CancellationToken.None);
        }
    }
}
