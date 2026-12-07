/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>#10527: the reader's as-of instant. A <see cref="DateTimeKind.Local"/> value is converted to UTC from the host's
/// zone, so a caller passing a local clock reading on a host behind UTC does not take a day-old size for today's. A UTC or
/// unspecified value is read as UTC. The zone is a fixed one, so the test does not depend on the host's.</summary>
public sealed class DarlingPerfCastMaintenanceReaderAsOfTests
{
    [Fact]
    public void ALocalAsOf_IsConvertedToUtc_AndAUtcOrUnspecifiedOneIsReadAsUtc()
    {
        var fiveBehind = TimeZoneInfo.CreateCustomTimeZone("perfcast-test-utc-5", TimeSpan.FromHours(-5), "UTC-5", "UTC-5");
        var noon = new DateTime(2026, 11, 30, 12, 0, 0, DateTimeKind.Unspecified);

        var local = DarlingPerfCastMaintenanceReader.AsOfUtc(new DateTime(2026, 11, 30, 7, 0, 0, DateTimeKind.Local), fiveBehind);
        Assert.Equal(noon, local);
        Assert.Equal(DateTimeKind.Utc, local.Kind);

        foreach (var kind in new[] { DateTimeKind.Utc, DateTimeKind.Unspecified })
        {
            var asOf = DarlingPerfCastMaintenanceReader.AsOfUtc(DateTime.SpecifyKind(noon, kind), fiveBehind);
            Assert.Equal(noon, asOf);
            Assert.Equal(DateTimeKind.Utc, asOf.Kind);
        }
    }
}

/* #1776 own-store: the fixture seeds its own scratch database, so nothing here shares rows with another test. */
/// <summary>#10527: the PerfCast maintenance window read on seeded <c>job_history</c> and <c>database_size_stats</c> rows.
/// One server five hours behind UTC with a tagged job that runs daily at 01:00 local and grows with data, a failed run,
/// a step row, a row stored twice, a run before the lookback, an untagged job, and size rows that must not count
/// (tempdb, a log file, a collection with a failed used-space probe). A second server runs an Agent backup job. A
/// second test reads runs on both sides of a daylight-saving change, through a stored zone id and through offsets
/// alone, with a size total missing, the lookback edge, backup jobs judged by step text and a server with no job
/// history. A third test judges one Agent job at a time as a backup job or not, by step text or by name. The as-of instant
/// is fixed, so nothing reads the clock.</summary>
public sealed class DarlingPerfCastMaintenanceReaderLiveTests
{
    private const string ServerName = "darling-perfcast-maint-a";
    private const string OtherServerName = "darling-perfcast-maint-b";
    private const string IndexJob = "Nightly index work";
    private const string UntaggedJob = "Hourly cleanup";
    private const int OffsetMinutes = -300;
    private const long IdBase = 105270000;
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly int OtherServerId = ServerIdHelper.GetDeterministicHashCode(OtherServerName);
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);
    private static long _nextId;

    [Fact]
    public async Task TaggedRuns_CarryTheServerTotalAtTheirUtcStart_AndProjectAcrossTheWindow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast maintenance read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await SeedAsync(connection, ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var read = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, ServerId, ["NIGHTLY INDEX WORK"], AsOf, 14, 30, ct);

        Assert.Equal(OffsetMinutes, read.UtcOffsetMinutes);
        Assert.True(read.ClockCollected);
        Assert.False(read.HasAgentBackupJob);
        /* The database no collection could read is left out of every total and counted. Day -3's failed probe on a
           database that has a size on other days still drops that collection. */
        Assert.Equal(1, read.UnreadDatabases);
        Assert.Equal(1000m, read.CurrentDataSizeMb);
        /* Only the tagged job. Its runs are the outcome rows of local days -13 to 0 (the as-of instant is 07:00 local),
           plus the failed run, oldest first. The step row, the second copy, the run 20 days back and the other server's
           rows are not read. */
        var job = Assert.Single(read.Jobs);
        /* The job comes back under the name it was asked by, the name its runs matched (#10632). */
        Assert.Equal("NIGHTLY INDEX WORK", job.JobName);
        Assert.Equal(15, job.Runs.Count);
        Assert.Single(job.Runs, r => r.Outcome == MaintenanceRunOutcome.Failed);
        var succeeded = job.Runs.Where(r => r.Outcome == MaintenanceRunOutcome.Succeeded).ToList();
        Assert.Equal(14, succeeded.Count);
        Assert.Equal(LocalDay(-13).AddHours(1), succeeded[0].StartLocal);
        Assert.Equal(LocalDay(0).AddHours(1), succeeded[^1].StartLocal);
        /* 01:00 local is 06:00 UTC, so each run pairs with that UTC day's 03:00 total, 1000 MB + 10 MB a day. Read as
           UTC, 01:00 would pair with the day before. Day -3's 05:00 collection has a failed probe and is not a total, so
           day -3's run keeps 03:00's 970 MB. tempdb and the log are not in any total. */
        Assert.Equal(Enumerable.Range(-13, 14).Select(d => 1000m + 10m * d).ToArray(), succeeded.Select(r => r.DataSizeMb!.Value).ToArray());

        var other = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, OtherServerId, [IndexJob], AsOf, 14, 30, ct);
        Assert.True(other.HasAgentBackupJob);
        Assert.Equal(0, other.UtcOffsetMinutes);
        /* No zone or offset is collected for the other server, so its runs were read as UTC, and the answer says so. */
        Assert.False(other.ClockCollected);
        var otherResult = await DarlingPerfCastMaintenanceReader.ProjectAsync(
            dataSource, OtherServerId, [new MaintenanceJobTag(IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0))], AsOf, 14, 1m, 30, ct);
        Assert.Contains(MaintenanceWindowProjection.NoServerClockAssumption, otherResult.Assumptions);

        var result = await DarlingPerfCastMaintenanceReader.ProjectAsync(
            dataSource, ServerId, [new MaintenanceJobTag(IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0))], AsOf, 14, 1m, 30, ct);
        var p = Assert.Single(result.Jobs);
        /* Duration 6000 s plus 4 s per MB, 10000 s at today's 1000 MB, inside 01:00 to 06:00 until 3x data. */
        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, p.Status);
        Assert.Equal(3.00m, p.CrossingGrowth);
        Assert.Equal(1, p.FailedRunsLeftOut);
        Assert.Contains(MaintenanceWindowProjection.BackupsOutsideAgentAssumption, result.Assumptions);
        Assert.Contains(MaintenanceWindowProjection.UnreadDatabasesAssumption(1), result.Assumptions);
        Assert.DoesNotContain(MaintenanceWindowProjection.NoServerClockAssumption, result.Assumptions);
        Assert.True(result.Untested);
    }

    private const string ZoneServerName = "darling-perfcast-maint-c";
    private const string OffsetServerName = "darling-perfcast-maint-d";
    private const string NoHistoryServerName = "darling-perfcast-maint-e";
    private static readonly int ZoneServerId = ServerIdHelper.GetDeterministicHashCode(ZoneServerName);
    private static readonly int OffsetServerId = ServerIdHelper.GetDeterministicHashCode(OffsetServerName);
    private static readonly int NoHistoryServerId = ServerIdHelper.GetDeterministicHashCode(NoHistoryServerName);
    private static readonly DateTime SizeDayZero = new(2026, 10, 15, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime MissingSizeDay = new(2026, 11, 5, 0, 0, 0, DateTimeKind.Unspecified);

    /* The US change back from daylight time is 2026-11-01 at 02:00 local. The job runs at 01:00 local on 7 days before it
       (UTC-4, 05:00 UTC) and 7 days after it (UTC-5, 06:00 UTC). */
    private static readonly DateTime[] DstRunDays =
        Enumerable.Range(25, 7).Select(d => new DateTime(2026, 10, d, 0, 0, 0, DateTimeKind.Unspecified))
            .Concat(Enumerable.Range(2, 7).Select(d => new DateTime(2026, 11, d, 0, 0, 0, DateTimeKind.Unspecified)))
            .ToArray();

    /* Failed runs after the last successful one, at the larger sizes of late November. */
    private static readonly DateTime[] NewerFailedRuns =
    [
        new(2026, 11, 20, 1, 0, 0, DateTimeKind.Unspecified),
        new(2026, 11, 21, 1, 0, 0, DateTimeKind.Unspecified),
    ];

    /// <summary>The size total collected at 05:30 UTC on <paramref name="utcDay"/>: 1000 MB plus 5 MB a day from
    /// 2026-10-15.</summary>
    private static decimal SizeOn(DateTime utcDay) => 1000m + 5m * (decimal)(utcDay.Date - SizeDayZero).TotalDays;

    /// <summary>The total a 01:00 local run pairs with: before the change it is 05:00 UTC, so the day before's 05:30 total,
    /// 23.5 hours old. After it is 06:00 UTC, so that day's total. The 2026-11-05 total is missing, and the day before's is
    /// 24.5 hours old, past the 24-hour limit, so that run has no size.</summary>
    private static decimal? PairedSize(DateTime runDay) =>
        runDay.Month == 10 ? SizeOn(runDay.AddDays(-1)) : runDay == MissingSizeDay ? (decimal?)null : SizeOn(runDay);

    [Fact]
    public async Task RunsAcrossADaylightSavingChange_PairThroughTheClockInForceAtEachRun()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast maintenance read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await SeedDstAsync(connection, ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tag = new MaintenanceJobTag(IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0));
        var expectedSizes = DstRunDays.Select(PairedSize).ToArray();

        /* One server stores its zone id in a single snapshot from after the change, and one stores only offsets, in two
           snapshots (UTC-4, then UTC-5 from the change on). Both read the same pairing. A fixed latest offset (UTC-5) would
           pair every run before the change with its own day's total, and the lookback start would be 07:00, not 08:00. */
        foreach (var serverId in new[] { ZoneServerId, OffsetServerId })
        {
            var read = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, serverId, [IndexJob], AsOf, 45, 30, ct);

            Assert.Equal(-300, read.UtcOffsetMinutes);
            Assert.Equal(serverId == ZoneServerId ? "Eastern Standard Time" : null, read.TimeZoneId);
            Assert.True(read.JobHistoryCollected);
            Assert.Equal(SizeOn(AsOf), read.CurrentDataSizeMb);
            var job = Assert.Single(read.Jobs);
            /* The lookback starts 45 days before the as-of instant, 2026-10-16 12:00 UTC, 08:00 local daylight time. The
               failed run at 08:30 local is in it and the one at 07:30 is not. */
            var failed = job.Runs.Where(r => r.Outcome == MaintenanceRunOutcome.Failed).Select(r => r.StartLocal).ToArray();
            Assert.Equal(new[] { new DateTime(2026, 10, 16, 8, 30, 0, DateTimeKind.Unspecified) }.Concat(NewerFailedRuns).ToArray(), failed);
            var succeeded = job.Runs.Where(r => r.Outcome == MaintenanceRunOutcome.Succeeded).ToList();
            Assert.Equal(DstRunDays.Select(d => d.AddHours(1)).ToArray(), succeeded.Select(r => r.StartLocal).ToArray());
            Assert.Equal(expectedSizes, succeeded.Select(r => r.DataSizeMb).ToArray());

            var result = await DarlingPerfCastMaintenanceReader.ProjectAsync(dataSource, serverId, [tag], AsOf, 45, 1m, 30, ct);
            var p = Assert.Single(result.Jobs);
            /* The 06:00 deadline is 06:00 local on both sides of the change: 5 hours from 01:00. The line is 6000 s plus
               4 s per MB on 13 sized runs. Today's size is the newest total, 1230 MB, not the last successful run's
               1120 MB and not the newer failed runs' sizes, so the crossing is 12000 / 4920 = 2.44x. */
            Assert.Equal(18000d, p.WindowSeconds);
            Assert.Equal(13, p.FittedRuns);
            Assert.Equal(3, p.FailedRunsLeftOut);
            Assert.Equal(1, p.RunsWithoutSizeLeftOut);
            Assert.Equal(1230m, p.CurrentDataSizeMb);
            Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, p.Status);
            Assert.Equal(2.44m, p.CrossingGrowth);
        }

        /* A job named for backup cleanup whose step reports other work is not a backup job. A job whose step reports a
           BACKUP DATABASE is one, whatever its name. */
        var zone = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, ZoneServerId, [IndexJob], AsOf, 45, 30, ct);
        Assert.False(zone.HasAgentBackupJob);
        var zoneResult = await DarlingPerfCastMaintenanceReader.ProjectAsync(dataSource, ZoneServerId, [tag], AsOf, 45, 1m, 30, ct);
        Assert.Contains(MaintenanceWindowProjection.BackupsOutsideAgentAssumption, zoneResult.Assumptions);
        var offset = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, OffsetServerId, [IndexJob], AsOf, 45, 30, ct);
        Assert.True(offset.HasAgentBackupJob);

        /* A server with no job history at all cannot be judged for Agent backups. */
        var none = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, NoHistoryServerId, [IndexJob], AsOf, 45, 30, ct);
        Assert.False(none.JobHistoryCollected);
        Assert.Empty(none.Jobs);
        Assert.Null(none.CurrentDataSizeMb);
        var noneResult = await DarlingPerfCastMaintenanceReader.ProjectAsync(dataSource, NoHistoryServerId, [tag], AsOf, 45, 1m, 30, ct);
        Assert.Contains(MaintenanceWindowProjection.JobHistoryNotCollectedAssumption, noneResult.Assumptions);
        Assert.DoesNotContain(MaintenanceWindowProjection.BackupsOutsideAgentAssumption, noneResult.Assumptions);
    }

    private const string BackupServerName = "darling-perfcast-maint-f";
    private static readonly int BackupServerId = ServerIdHelper.GetDeterministicHashCode(BackupServerName);

    /// <summary>One job on a server, its outcome row and one step row with the step text Agent stores. A backup job that
    /// writes its output to a file (sqlcmd -o) or runs as a maintenance plan (DTExec) stores only a wrapper message, so it
    /// is found by name. A job named for backup history cleanup is not a backup job, by name or step name. A job whose
    /// step text reports a BACKUP DATABASE is one, whatever its name.</summary>
    [Theory]
    [InlineData("DatabaseBackup - USER_DATABASES - FULL", "DatabaseBackup - USER_DATABASES - FULL", "Executed as user: X. The step succeeded.", true)]
    [InlineData("Nightly Backups.Subplan_1", "Subplan_1",
        "Executed as user: X. Microsoft (R) SQL Server Execute Package Utility. Started: 1:00:00 AM. DTExec: The package execution returned DTSER_SUCCESS (0). The step succeeded.", true)]
    [InlineData("Purge backup history", "Purge backup history", "Executed as user: X. The step succeeded.", false)]
    [InlineData("sp_delete_backuphistory", "sp_delete_backuphistory", "Executed as user: X. The step succeeded.", false)]
    [InlineData("Nightly safety copy", "step one",
        "Processed 100 pages for database, file 1 on file 1. BACKUP DATABASE successfully processed 100 pages in 0.1 seconds.", true)]
    /* A backup step beside a retention step in the same job: the cleanup words count against the step that holds them,
       and against the job only through the job's own name. */
    [InlineData("Nightly maintenance", "Back up databases", "Executed as user: X. The step succeeded.", true,
        "Delete expired backup files", "Executed as user: X. The step succeeded.")]
    [InlineData("DatabaseBackup - USER_DATABASES - FULL", "DatabaseBackup - USER_DATABASES - FULL", "Executed as user: X. The step succeeded.", true,
        "Cleanup old backups", "Executed as user: X. The step succeeded.")]
    [InlineData("Nightly backups", "Full copies", "Executed as user: X. The step succeeded.", true,
        "Cleanup old files", "Executed as user: X. The step succeeded.")]
    /* A job that verifies or restores backups is not a backup job, unless its step text shows a backup. */
    [InlineData("Verify backup files", "Verify backup files", "Executed as user: X. The backup set on file 1 is valid. The step succeeded.", false)]
    [InlineData("Restore backup", "Restore backup", "Executed as user: X. The step succeeded.", false)]
    [InlineData("Backup and verify", "Backup and verify",
        "Processed 100 pages for database, file 1 on file 1. BACKUP DATABASE successfully processed 100 pages in 0.1 seconds. The backup set on file 1 is valid.", true)]
    /* The job name's words count against every name: a restore job's backup-named step does not make it a backup job. */
    [InlineData("Restore backup to QA", "Download latest backup", "Executed as user: X. The step succeeded.", false)]
    /* Found by its category, a job is not a backup job when a step names backups beside one of the words. */
    [InlineData("Nightly check", "Full copies", "Executed as user: X. The step succeeded.", true, null, null, "Backups")]
    [InlineData("Nightly check", "Verify backup files", "Executed as user: X. The step succeeded.", false, null, null, "Backups")]
    /* The words count only whole: a per-database job for a database named for order history is a backup job. */
    [InlineData("DatabaseBackup - OrderHistory - FULL", "DatabaseBackup - OrderHistory - FULL", "Executed as user: X. The step succeeded.", true)]
    /* #10632: a word joined to the backup by "and" is the backup job's own later work, so a combined job that shows no
       BACKUP text is found by name, and a word that starts with one of the stems counts. */
    [InlineData("Backup and verify", "Backup and verify", "Executed as user: X. The step succeeded.", true)]
    [InlineData("Nightly Backup and Verify.Subplan_1", "Subplan_1",
        "Executed as user: X. Microsoft (R) SQL Server Execute Package Utility. Started: 1:00:00 AM. DTExec: The package execution returned DTSER_SUCCESS (0). The step succeeded.", true)]
    [InlineData("Backup verification", "Backup verification", "Executed as user: X. The step succeeded.", false)]
    [InlineData("Verify backup and cleanup", "Verify backup and cleanup", "Executed as user: X. The step succeeded.", false)]
    /* #10632: the database segment of a backup wrapper's name names the databases backed up, so a database named for
       history is no cleanup. A three-part name that is no backup wrapper keeps its words, so a history cleanup is not a
       backup job. Every word joined to the backup in a row is the backup job's own work. */
    [InlineData("DatabaseBackup - HistoryArchive - FULL", "DatabaseBackup - HistoryArchive - FULL", "Executed as user: X. The step succeeded.", true)]
    [InlineData("Backup - HistoryCleanup - Weekly", "Backup - HistoryCleanup - Weekly", "Executed as user: X. The step succeeded.", false)]
    [InlineData("Nightly Backup and Verify and Cleanup", "Nightly Backup and Verify and Cleanup", "Executed as user: X. The step succeeded.", true)]
    public async Task AgentBackupJob_IsFoundByStepTextOrByName_AndHistoryCleanupIsNot(
        string jobName, string stepName, string stepText, bool isBackup, string? secondStepName = null, string? secondStepText = null,
        string category = "Database Maintenance")
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast maintenance read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, BackupServerId, BackupServerName, ct);
            var start = LocalDay(-1).AddHours(2);
            await SeedRun(connection, ct, BackupServerId, BackupServerName, jobName, 0, start, 1, 60L, message: "The job succeeded.", category: category);
            await SeedRun(connection, ct, BackupServerId, BackupServerName, jobName, 1, start, 1, 60L, message: stepText, stepName: stepName, category: category);
            if (secondStepName is not null)
            {
                await SeedRun(connection, ct, BackupServerId, BackupServerName, jobName, 2, start.AddMinutes(1), 1, 5L, message: secondStepText, stepName: secondStepName,
                    category: category);
            }
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var read = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, BackupServerId, [IndexJob], AsOf, 14, 30, ct);

        Assert.True(read.JobHistoryCollected);
        Assert.Equal(isBackup, read.HasAgentBackupJob);
    }

    private const string StaleSizeServerName = "darling-perfcast-maint-g";
    private static readonly int StaleSizeServerId = ServerIdHelper.GetDeterministicHashCode(StaleSizeServerName);

    [Fact]
    public async Task TodaysSize_OlderThanTheSizeAge_GivesNoGrowthNumber_AndNamesItsDate()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast maintenance read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, StaleSizeServerId, StaleSizeServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes) VALUES ($1, $2, $3, $4, $5)",
                CollectionIdGenerator.Next(), LocalDay(-30), StaleSizeServerId, StaleSizeServerName, 0);
            /* Size totals at 00:30 UTC on days -13 to -3, then none: the newest is 83.5 hours before the as-of instant. Each
               run at 01:00 pairs with its own day's total, 30 minutes old. */
            for (var d = -13; d <= -3; d++)
            {
                var size = 1000m + 10m * d;
                await SeedFile(connection, ct, StaleSizeServerId, StaleSizeServerName, LocalDay(d).AddMinutes(30), "SalesDb", 1, "ROWS", size);
                await SeedRun(connection, ct, StaleSizeServerId, StaleSizeServerName, IndexJob, 0, LocalDay(d).AddHours(1), 1, 6000L + 4L * (long)size);
            }
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var read = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, StaleSizeServerId, [IndexJob], AsOf, 14, 30, ct);

        Assert.Null(read.CurrentDataSizeMb);
        Assert.Equal(LocalDay(-3).AddMinutes(30), read.StaleDataSizeAtUtc);
        Assert.Equal(11, Assert.Single(read.Jobs).Runs.Count(r => r.DataSizeMb is not null));

        var result = await DarlingPerfCastMaintenanceReader.ProjectAsync(
            dataSource, StaleSizeServerId, [new MaintenanceJobTag(IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0))], AsOf, 14, 1m, 30, ct);
        var p = Assert.Single(result.Jobs);
        Assert.Equal(MaintenanceProjectionStatus.NoGrowthNumber, p.Status);
        Assert.Null(p.CrossingGrowth);
        Assert.Null(p.CurrentDataSizeMb);
        Assert.Contains(MaintenanceWindowProjection.StaleDataSizeAssumption(LocalDay(-3).AddMinutes(30)), result.Assumptions);
    }

    private const string FoldServerName = "darling-perfcast-maint-h";
    private const string FoldLateBackupServerName = "darling-perfcast-maint-i";
    private static readonly int FoldServerId = ServerIdHelper.GetDeterministicHashCode(FoldServerName);
    private static readonly int FoldLateBackupServerId = ServerIdHelper.GetDeterministicHashCode(FoldLateBackupServerName);

    /* 2026-11-01 06:15 UTC is 01:15 local in the second pass of the US fall-back hour (UTC-5). 05:45 UTC was 01:45 local
       in the first pass (UTC-4), so its wall-clock value is later than the as-of instant's. */
    private static readonly DateTime FoldAsOf = new(2026, 11, 1, 6, 15, 0, DateTimeKind.Utc);

    [Fact]
    public async Task RunsInBothPassesOfAFallBackHour_AreRead_AndRunsPastTheLookbackEdgesAreNot()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast maintenance read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            foreach (var (id, name) in new[] { (FoldServerId, FoldServerName), (FoldLateBackupServerId, FoldLateBackupServerName) })
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, id, name, ct);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes, time_zone_id) VALUES ($1, $2, $3, $4, $5, $6)",
                    CollectionIdGenerator.Next(), new DateTime(2026, 10, 1, 0, 0, 0, DateTimeKind.Unspecified), id, name, -240, "Eastern Standard Time");
            }

            /* The one-day lookback starts 2026-10-31 06:15 UTC, 02:15 local daylight time. */
            foreach (var local in new[]
                     {
                         new DateTime(2026, 10, 31, 2, 10, 0), /* 06:10 UTC, before the lookback */
                         new DateTime(2026, 10, 31, 2, 20, 0), /* 06:20 UTC */
                         new DateTime(2026, 11, 1, 1, 45, 0),  /* 05:45 UTC, the first pass */
                         new DateTime(2026, 11, 1, 1, 5, 0),   /* read as 05:05 UTC, the first pass: job history records no offset */
                         new DateTime(2026, 11, 1, 2, 30, 0),  /* 07:30 UTC, after the as-of instant */
                     })
            {
                await SeedRun(connection, ct, FoldServerId, FoldServerName, IndexJob, 0, local, 1, 600L, collectedAt: FoldAsOf);
            }
            /* An Agent backup job whose only run is in the first pass, and on the other server one whose only run is after
               the as-of instant. Every row is collected at the as-of instant, which the read reads up to. */
            await SeedRun(connection, ct, FoldServerId, FoldServerName, "Nightly full backup", 0, new DateTime(2026, 11, 1, 1, 50, 0), 1, 60L, collectedAt: FoldAsOf);
            await SeedRun(connection, ct, FoldLateBackupServerId, FoldLateBackupServerName, "Nightly full backup", 0, new DateTime(2026, 11, 1, 2, 30, 0), 1, 60L, collectedAt: FoldAsOf);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var read = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, FoldServerId, [IndexJob], FoldAsOf, 1, 30, ct);

        var job = Assert.Single(read.Jobs);
        Assert.Equal(
            new[] { new DateTime(2026, 10, 31, 2, 20, 0), new DateTime(2026, 11, 1, 1, 5, 0), new DateTime(2026, 11, 1, 1, 45, 0) },
            job.Runs.Select(r => r.StartLocal).ToArray());
        Assert.True(read.HasAgentBackupJob);

        var late = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, FoldLateBackupServerId, [IndexJob], FoldAsOf, 1, 30, ct);
        Assert.True(late.JobHistoryCollected);
        Assert.False(late.HasAgentBackupJob);
    }

    private const string SpringServerName = "darling-perfcast-maint-j";
    private static readonly int SpringServerId = ServerIdHelper.GetDeterministicHashCode(SpringServerName);

    /// <summary>#10632: a server with only a UTC offset collected springs forward at 2026-03-08 07:00 UTC (02:00 local
    /// standard time), and its next snapshot, at 07:10 UTC, has the daylight offset. A run at 03:05 local started at 07:05
    /// UTC. Read through the older offset it lands at 08:05 UTC, past the snapshot that saw the daylight offset in force,
    /// so it reads through that snapshot's offset and pairs with the 06:00 UTC size total, not the 08:00 one. A run at
    /// 01:30 local before the change still reads through the standard offset.</summary>
    [Fact]
    public async Task ARunBetweenASpringForwardAndTheNextOffsetSnapshot_ReadsThroughTheNewOffset()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast maintenance read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, SpringServerId, SpringServerName, ct);
            const string snapshotSql =
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes) VALUES ($1, $2, $3, $4, $5)";
            await DarlingMcpTestData.ExecAsync(connection, ct, snapshotSql,
                CollectionIdGenerator.Next(), new DateTime(2026, 3, 1, 0, 0, 0, DateTimeKind.Unspecified), SpringServerId, SpringServerName, -300);
            await DarlingMcpTestData.ExecAsync(connection, ct, snapshotSql,
                CollectionIdGenerator.Next(), new DateTime(2026, 3, 8, 7, 10, 0, DateTimeKind.Unspecified), SpringServerId, SpringServerName, -240);

            await SeedFile(connection, ct, SpringServerId, SpringServerName, new DateTime(2026, 3, 8, 6, 0, 0), "SalesDb", 1, "ROWS", 1000m);
            await SeedFile(connection, ct, SpringServerId, SpringServerName, new DateTime(2026, 3, 8, 8, 0, 0), "SalesDb", 1, "ROWS", 2000m);
            /* Collected by the read's as-of instant, 2026-03-10 12:00 UTC. */
            await SeedRun(connection, ct, SpringServerId, SpringServerName, IndexJob, 0, new DateTime(2026, 3, 8, 1, 30, 0), 1, 600L, collectedAt: new DateTime(2026, 3, 9, 0, 0, 0));
            await SeedRun(connection, ct, SpringServerId, SpringServerName, IndexJob, 0, new DateTime(2026, 3, 8, 3, 5, 0), 1, 600L, collectedAt: new DateTime(2026, 3, 9, 0, 0, 0));
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var read = await DarlingPerfCastMaintenanceReader.ReadAsync(
            dataSource, SpringServerId, [IndexJob], new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Utc), 7, 30, ct);

        var runs = Assert.Single(read.Jobs).Runs;
        Assert.Equal(new[] { new DateTime(2026, 3, 8, 1, 30, 0), new DateTime(2026, 3, 8, 3, 5, 0) }, runs.Select(r => r.StartLocal).ToArray());
        /* 01:30 local standard time is 06:30 UTC, after the 06:00 total. */
        Assert.Equal(1000m, runs[0].DataSizeMb);
        /* 03:05 local daylight time is 07:05 UTC, before the 08:00 total. */
        Assert.Equal(1000m, runs[1].DataSizeMb);
    }

    private const string CollationServerName = "darling-perfcast-maint-k";
    private static readonly int CollationServerId = ServerIdHelper.GetDeterministicHashCode(CollationServerName);

    /// <summary>#10632: on a store with the C collation, the one a managed store is initialised with, <c>lower()</c> folds
    /// only ASCII. A job whose name has a capital outside ASCII is matched by a tag typed as job history shows it, and by
    /// one that differs only in ASCII case, through the same <c>lower()</c> the tag table's unique index uses.</summary>
    [Fact]
    public async Task ATagWithACapitalOutsideAscii_MatchesItsJob_OnACCollationStore()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast maintenance read test.");

        const string job = "Sauvegarde COMPLÈTE";
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, cCollation: true);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, CollationServerId, CollationServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes) VALUES ($1, $2, $3, $4, $5)",
                CollectionIdGenerator.Next(), LocalDay(-30), CollationServerId, CollationServerName, 0);
            await SeedRun(connection, ct, CollationServerId, CollationServerName, job, 0, LocalDay(-1).AddHours(1), 1, 600L);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        foreach (var tag in new[] { job, "  sauvegarde COMPLÈTE " })
        {
            var read = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, CollationServerId, [tag], AsOf, 14, 30, ct);
            Assert.Single(Assert.Single(read.Jobs, j => j.JobName == tag.Trim()).Runs);
            Assert.True(await DarlingPerfCastMaintenanceReader.RanInLastDaysAsync(dataSource, CollationServerId, tag, AsOf, 7, 30, ct));
        }
    }

    private static async Task SeedDstAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(c, ZoneServerId, ZoneServerName, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, OffsetServerId, OffsetServerName, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, NoHistoryServerId, NoHistoryServerName, ct);
        const string snapshotSql =
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes, time_zone_id) VALUES ($1, $2, $3, $4, $5, $6)";
        await DarlingMcpTestData.ExecAsync(c, ct, snapshotSql,
            CollectionIdGenerator.Next(), new DateTime(2026, 11, 20, 0, 0, 0, DateTimeKind.Unspecified), ZoneServerId, ZoneServerName, -300, "Eastern Standard Time");
        await DarlingMcpTestData.ExecAsync(c, ct, snapshotSql,
            CollectionIdGenerator.Next(), new DateTime(2026, 10, 1, 0, 0, 0, DateTimeKind.Unspecified), OffsetServerId, OffsetServerName, -240, DBNull.Value);
        await DarlingMcpTestData.ExecAsync(c, ct, snapshotSql,
            CollectionIdGenerator.Next(), new DateTime(2026, 11, 1, 7, 0, 0, DateTimeKind.Unspecified), OffsetServerId, OffsetServerName, -300, DBNull.Value);

        foreach (var (serverId, serverName) in new[] { (ZoneServerId, ZoneServerName), (OffsetServerId, OffsetServerName) })
        {
            for (var day = SizeDayZero; day <= AsOf.Date; day = day.AddDays(1))
            {
                if (day == MissingSizeDay) continue;
                await SeedFile(c, ct, serverId, serverName, day.AddHours(5).AddMinutes(30), "SalesDb", 1, "ROWS", SizeOn(day));
            }
        }

        foreach (var (serverId, serverName) in new[] { (ZoneServerId, ZoneServerName), (OffsetServerId, OffsetServerName) })
        {
            foreach (var day in DstRunDays)
            {
                /* The duration follows the total the run pairs with, and the run with no total follows its own day's. */
                var size = PairedSize(day) ?? SizeOn(day);
                await SeedRun(c, ct, serverId, serverName, IndexJob, 0, day.AddHours(1), 1, 6000L + 4L * (long)size);
            }
            await SeedRun(c, ct, serverId, serverName, IndexJob, 0, new DateTime(2026, 10, 16, 7, 30, 0, DateTimeKind.Unspecified), 0, 40L);
            await SeedRun(c, ct, serverId, serverName, IndexJob, 0, new DateTime(2026, 10, 16, 8, 30, 0, DateTimeKind.Unspecified), 0, 40L);
            foreach (var start in NewerFailedRuns)
            {
                await SeedRun(c, ct, serverId, serverName, IndexJob, 0, start, 0, 300L);
            }
        }

        var purge = new DateTime(2026, 11, 20, 2, 0, 0, DateTimeKind.Unspecified);
        await SeedRun(c, ct, ZoneServerId, ZoneServerName, "Purge backup history", 0, purge, 1, 5L, message: "The job succeeded.");
        await SeedRun(c, ct, ZoneServerId, ZoneServerName, "Purge backup history", 1, purge, 1, 5L, message: "Job history older than 30 days removed.");
        var copy = new DateTime(2026, 11, 20, 3, 0, 0, DateTimeKind.Unspecified);
        await SeedRun(c, ct, OffsetServerId, OffsetServerName, "Nightly safety copy", 0, copy, 1, 5L, message: "The job succeeded.");
        await SeedRun(c, ct, OffsetServerId, OffsetServerName, "Nightly safety copy", 1, copy, 1, 5L,
            message: "Processed 100 pages for database, file 1 on file 1. BACKUP DATABASE successfully processed 100 pages in 0.1 seconds.");
    }

    private static DateTime LocalDay(int day) => DateTime.SpecifyKind(AsOf.Date.AddDays(day), DateTimeKind.Unspecified);

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, OtherServerId, OtherServerName, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes) VALUES ($1, $2, $3, $4, $5)",
            CollectionIdGenerator.Next(), LocalDay(-30), ServerId, ServerName, OffsetMinutes);

        /* Size totals at 03:00 UTC each day, two data files of 500 MB + 5 MB a day each. */
        for (var d = -21; d <= 0; d++)
        {
            var at = LocalDay(d).AddHours(3);
            var each = 500m + 5m * d;
            await SeedFile(c, ct, ServerId, ServerName, at, "SalesDb", 1, "ROWS", each);
            await SeedFile(c, ct, ServerId, ServerName, at, "SalesDb", 3, "ROWS", each);
            await SeedFile(c, ct, ServerId, ServerName, at, "SalesDb", 2, "LOG", 777m);
            await SeedFile(c, ct, ServerId, ServerName, at, "tempdb", 1, "ROWS", 50000m);
            /* A database whose used size no collection could read, as an unreadable availability group secondary stores. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, total_size_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                CollectionIdGenerator.Next(), at, ServerId, ServerName, "ReplicaDb", 1, "file1", "ROWS", 4000m);
        }
        /* Day -3 at 05:00 UTC: file 3's used-space probe failed, so this collection is not a total. */
        await SeedFile(c, ct, ServerId, ServerName, LocalDay(-3).AddHours(5), "SalesDb", 1, "ROWS", 9000m);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, total_size_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
            CollectionIdGenerator.Next(), LocalDay(-3).AddHours(5), ServerId, ServerName, "SalesDb", 3, "file3", "ROWS", 9000m);

        /* The tagged job at 01:00 local each day, 6000 s plus 4 s per MB of that day's total. Day -20 is before the
           14-day lookback. */
        foreach (var d in Enumerable.Range(-13, 14).Append(-20))
        {
            var seconds = 6000L + 4L * (long)(1000m + 10m * d);
            await SeedRun(c, ct, ServerId, ServerName, IndexJob, 0, LocalDay(d).AddHours(1), 1, seconds);
        }
        /* A second copy of day -2's outcome row, the same instance id, stored by a later collection. */
        await SeedRun(c, ct, ServerId, ServerName, IndexJob, 0, LocalDay(-2).AddHours(1), 1, 6000L + 4L * 980L, instanceId: InstanceOf(LocalDay(-2).AddHours(1)));
        /* A failed run, and a step row of a successful one. */
        await SeedRun(c, ct, ServerId, ServerName, IndexJob, 0, LocalDay(-5).AddHours(3), 0, 50L);
        await SeedRun(c, ct, ServerId, ServerName, IndexJob, 1, LocalDay(-4).AddHours(1), 1, 99999L);
        await SeedRun(c, ct, ServerId, ServerName, UntaggedJob, 0, LocalDay(-1).AddHours(4), 1, 30L);
        /* The other server runs the same job name and an Agent backup job. */
        await SeedRun(c, ct, OtherServerId, OtherServerName, IndexJob, 0, LocalDay(-1).AddHours(1), 1, 10L);
        await SeedRun(c, ct, OtherServerId, OtherServerName, "Nightly full backup", 0, LocalDay(-1).AddHours(2), 1, 10L);
    }

    private static long InstanceOf(DateTime at) => (long)(at - LocalDay(-30)).TotalHours;

    private static Task SeedRun(NpgsqlConnection c, CancellationToken ct, int serverId, string serverName, string job, int stepId,
        DateTime startLocal, int status, long seconds, long? instanceId = null, string? message = null, string? stepName = null,
        string category = "Database Maintenance", DateTime? collectedAt = null) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id,
                                       job_id, job_name, job_enabled, category_name, step_id, step_name, run_status,
                                       run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
              VALUES ($1, $2, $3, $4, $5, $6, $7, true, $15, $8, $9, $10, $11, $12, $13, 0, $14)",
            IdBase + Interlocked.Increment(ref _nextId), DateTime.SpecifyKind(collectedAt ?? AsOf, DateTimeKind.Unspecified), serverId, serverName,
            (instanceId ?? InstanceOf(startLocal)) * 10 + stepId, "job-" + job, job, stepId,
            stepName ?? (stepId == 0 ? "(Job outcome)" : "step one"), status, status == 0 ? "Failed" : "Succeeded", startLocal, seconds,
            (object?)message ?? DBNull.Value, category);

    private static Task SeedFile(NpgsqlConnection c, CancellationToken ct, int serverId, string serverName, DateTime at, string database,
        int fileId, string type, decimal used) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            CollectionIdGenerator.Next(), at, serverId, serverName, database, fileId, "file" + fileId, type, used, used);
}
