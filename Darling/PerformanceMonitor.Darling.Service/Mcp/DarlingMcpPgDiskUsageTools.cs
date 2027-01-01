/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #12096, #12097: <c>get_pg_disk_usage</c>, the WAL archiver's health and the disk PostgreSQL itself uses (<c>pg_wal</c>, temp files, log directory,
/// tablespaces), from the stored five-minute <c>pg_disk_usage</c> snapshots through <see cref="DarlingPgDiskUsageReader"/>. One read carries both
/// because a failing archiver fills <c>pg_wal</c>. Each part has its own status: <c>precondition</c> names the grant, <c>off</c> is archiving
/// switched off, and volume free space is <c>not_collected</c> because core PostgreSQL has no source for it.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgDiskUsageTools
{
    /// <summary>The default window, a day, so the WAL growth is a day's.</summary>
    internal const int DefaultHoursBack = 24;

    /// <summary>The longest window: the collector's 30-day retention.</summary>
    internal const int MaxHoursBack = 720;

    private const string CollectorTable = "pg_disk_usage";

    /// <summary>The grant that opens the directory listings, named once so every part says the same thing.</summary>
    internal const string MonitorGrant = "GRANT pg_monitor TO <the monitoring login>;";

    /// <summary>The honest answer for free space: PostgreSQL has no function for it in any version (#12097).</summary>
    internal const string FreeSpaceNote =
        "Free space on the volume is not reported. Core PostgreSQL has no function that returns it in any version, so this read states what PostgreSQL itself uses and invents no free-bytes figure. " +
        "On a self-hosted server a host agent or an extension such as system_stats would be the source. On a managed service it is the provider's own monitoring.";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_disk_usage"), Description(
        "WAL archiving health and the disk a PostgreSQL server uses itself: pg_wal, temp files, the log directory and tablespaces. <<GUIDE>> " +
        "The pg_disk_usage collector (every 5 minutes, every PostgreSQL target but Aurora) stores one snapshot. archiving has status off when archive_mode is off (a choice, not a failure) and observed otherwise: " +
        "archived_count and failed_count, failures_since_previous_snapshot (null across a statistics reset), currently_failing (the last failure is newer than the last success), last_failed_wal, and ready_files, the .ready backlog in archive_status that is WAL waiting to ship. A failing archive_command piles WAL up in pg_wal until the volume fills and the server stops. " +
        "disk has wal, temp, log and tablespaces, each with its own status (observed, precondition with the GRANT that opens it, or not_collected), and wal.growth_bytes over the window. disk.free_space is always not_collected: core PostgreSQL has no free-space function, so none is invented. " +
        "temp covers the default tablespace's pgsql_tmp only, and tablespaces includes pg_default and pg_global. Tablespace sizes are measured hourly, not every 5 minutes: tablespaces.measured_at says when, and a snapshot between measurements carries the last ones. snapshots[] are the stored rows behind the figures. Reads the pg_disk_usage collector, never a monitored server. " +
        "Status words: empty (no snapshot in the window), unavailable (the collector has not stored one), precondition (the collector's latest run was refused or denied), not_collected (Aurora: no local WAL volume or archiver).")]
    public static async Task<string> GetPgDiskUsage(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of snapshots ending at as_of (default 24). wal.growth_bytes compares the newest snapshot with the oldest in this window.")] [HoursBackLimit(MaxHoursBack)] int hours_back = DefaultHoursBack,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var stored = await DarlingPgDiskUsageReader.ReadAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, CollectorTable,
                "wal.growth_bytes covers only effective_start onward, so a short history understates it.",
                emptyAnswer: stored.Count == 0, cancellationToken: cancellationToken);

            if (stored.Count == 0)
            {
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken);
                if (unmet is not null) return unmet;

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    McpHelpers.Status("unavailable",
                        $"No disk usage snapshot in the {hours_back}-hour window ending {Format(windowEnd)}. The pg_disk_usage collector runs every 5 minutes, so a server it has not reached yet has none.",
                        notice.AsHints()),
                    cancellationToken, start);
            }

            /* #12096: a server older than PostgreSQL 12 has no pg_ls_tmpdir() or pg_ls_archive_statusdir(), so the collector stores NULL for those two parts and this read says so. */
            var (postgresMajor, _) = await DarlingEngineCapability.PostgresTargetFactsAsync(postgres, resolved.ServerId, cancellationToken);
            var newest = stored[^1];
            var previous = stored.Count >= 2 ? stored[^2] : null;
            var oldest = stored[0];
            var growthHours = (newest.CapturedAt - oldest.CapturedAt).TotalHours;

            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                as_of = Format(windowEnd),
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                captured_at = Format(newest.CapturedAt),
                archiving = Archiving(newest, previous, postgresMajor),
                disk = Disk(newest, oldest, growthHours, postgresMajor),
                snapshots = stored.Select(r => new
                {
                    captured_at = Format(r.CapturedAt),
                    failed_count = r.FailedCount,
                    archive_ready_files = r.ArchiveReadyFiles,
                    wal_dir_bytes = r.WalDirBytes,
                    temp_dir_bytes = r.TempDirBytes,
                    log_dir_bytes = r.LogDirBytes,
                }),
                note = "Times are UTC and sizes are bytes. snapshots[] holds the oldest snapshot in the window, the one before the newest and the newest. " +
                       "failures_since_previous_snapshot is the difference between the two newest failed_count values and is null when the archiver's statistics were reset between them.",
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_disk_usage", ex);
        }
    }

    /// <summary>True for a server that reports a major below 12. An unknown major (null or 0) makes no claim.</summary>
    internal static bool TooOldForDirectoryListings(int? postgresMajor) => postgresMajor is > 0 and < 12;

    private static string NeedsPostgres12Message(string function, int postgresMajor) =>
        $"{function}() needs PostgreSQL 12, and this server runs PostgreSQL {postgresMajor}, so the collector does not read it.";

    /// <summary>The archiving part: off when <c>archive_mode</c> is off, otherwise the counters and the backlog (#12096).</summary>
    internal static object Archiving(DarlingPgDiskUsageReader.PgDiskUsageRow newest, DarlingPgDiskUsageReader.PgDiskUsageRow? previous, int? postgresMajor = null)
    {
        if (!DarlingPgDiskUsageReader.ArchivingOn(newest.ArchiveMode))
        {
            return new
            {
                status = "off",
                archive_mode = newest.ArchiveMode,
                message = "archive_mode is off, so this server does not archive WAL. That is a configuration choice, not a failing archiver. " +
                          "Without archiving there is no continuous backup of WAL to restore from, which is worth knowing if a backup tool was expected to be shipping it.",
            };
        }

        var failures = previous is null ? null : DarlingPgDiskUsageReader.FailuresBetween(previous, newest);
        var currentlyFailing = newest.LastFailedTime is { } failed && (newest.LastArchivedTime is not { } archived || failed > archived);
        var backlogReadable = newest.ArchiveStatusReadable == true && newest.ArchiveReadyFiles is not null;
        var tooOld = TooOldForDirectoryListings(postgresMajor);
        return new
        {
            status = "observed",
            archive_mode = newest.ArchiveMode,
            archived_count = newest.ArchivedCount,
            failed_count = newest.FailedCount,
            failures_since_previous_snapshot = failures,
            currently_failing = currentlyFailing,
            last_archived_at = Format(newest.LastArchivedTime),
            last_failed_at = Format(newest.LastFailedTime),
            last_failed_wal = newest.LastFailedWal,
            statistics_reset_at = Format(newest.ArchiverStatsReset),
            ready_files = backlogReadable ? newest.ArchiveReadyFiles : null,
            backlog_status = backlogReadable ? "observed" : tooOld ? "not_collected" : "precondition",
            backlog_message = tooOld
                ? NeedsPostgres12Message("pg_ls_archive_statusdir", postgresMajor!.Value) + " The backlog is unknown and is not zero."
                : backlogReadable
                ? "ready_files counts the .ready files in archive_status: WAL segments waiting for the archive_command. A healthy archiver keeps it near zero."
                : "The login cannot list archive_status, so the backlog is unknown and is not zero. Run " + MonitorGrant + " (or GRANT EXECUTE ON FUNCTION pg_ls_archive_statusdir() TO <the monitoring login>;). pg_ls_archive_statusdir needs PostgreSQL 12 or later.",
            alert_backlog_files = PerformanceMonitor.Alerting.PostgresAlertEvaluator.ArchiveBacklogReadyFiles,
        };
    }

    /// <summary>The disk part: what PostgreSQL itself uses, each directory with its own status, and the free space the engine cannot report (#12097).</summary>
    internal static object Disk(DarlingPgDiskUsageReader.PgDiskUsageRow newest, DarlingPgDiskUsageReader.PgDiskUsageRow oldest, double growthHours, int? postgresMajor = null)
    {
        object Dir(bool? readable, long? bytes, long? files, string function) => readable == true && bytes is not null
            ? new { status = "observed", bytes, files }
            : new
            {
                status = "precondition",
                bytes = (long?)null,
                files = (long?)null,
                message = $"The login cannot read {function}(), so this size is unknown and is not zero. Run {MonitorGrant} (or GRANT EXECUTE ON FUNCTION {function}() TO <the monitoring login>;).",
            };

        object wal;
        if (newest.WalReadable == true && newest.WalDirBytes is long walBytes)
        {
            long? growth = oldest.WalDirBytes is long before && !ReferenceEquals(oldest, newest) ? walBytes - before : null;
            wal = new
            {
                status = "observed",
                bytes = walBytes,
                files = newest.WalDirFiles,
                growth_bytes = growth,
                growth_hours = growth is null ? (double?)null : Math.Round(growthHours, 2),
            };
        }
        else
        {
            wal = Dir(newest.WalReadable, null, null, "pg_ls_waldir");
        }

        object log = newest.LoggingCollector == false
            ? new
            {
                status = "not_collected",
                bytes = (long?)null,
                files = (long?)null,
                message = "logging_collector is off, so the server writes its log to stderr and there is no log directory for PostgreSQL to size.",
            }
            : Dir(newest.LogReadable, newest.LogDirBytes, newest.LogDirFiles, "pg_ls_logdir");

        return new
        {
            wal,
            temp = TooOldForDirectoryListings(postgresMajor)
                ? new
                {
                    status = "not_collected",
                    bytes = (long?)null,
                    files = (long?)null,
                    message = NeedsPostgres12Message("pg_ls_tmpdir", postgresMajor!.Value) + " The size is unknown and is not zero.",
                }
                : Dir(newest.TempReadable, newest.TempDirBytes, newest.TempDirFiles, "pg_ls_tmpdir"),
            log,
            tablespaces = Tablespaces(newest),
            free_space = new { status = "not_collected", message = FreeSpaceNote },
        };
    }

    private static object Tablespaces(DarlingPgDiskUsageReader.PgDiskUsageRow newest)
    {
        /* #12190: the stored array may hold only the base-backup element (a failed or denied sizing), which is no measurement: it reads like NULL. */
        var sized = PgBaseBackupSeen.HasTablespaces(newest.Tablespaces);
        if (newest.TablespacesReadable == true && !sized)
        {
            /* #12107: the login may size them, but this server's first measurement after a service start failed and there is no earlier one to carry. */
            return new
            {
                status = "unavailable",
                message = "Tablespace sizes have not been measured yet. They are measured hourly, and the next snapshot retries.",
            };
        }

        if (newest.TablespacesReadable != true || !sized)
        {
            return new
            {
                status = "precondition",
                message = "The login cannot size tablespaces, so these sizes are unknown and are not zero. Run GRANT pg_read_all_stats TO <the monitoring login>; (pg_monitor includes it).",
            };
        }

        var list = new List<object>();
        using var json = JsonDocument.Parse(newest.Tablespaces!);
        foreach (var item in json.RootElement.EnumerateArray())
        {
            /* #12190: the base-backup element shares this array and has no name, so it is not a tablespace. */
            if (!item.TryGetProperty("name", out _))
            {
                continue;
            }

            list.Add(new { name = item.GetProperty("name").GetString(), bytes = item.GetProperty("bytes").GetInt64() });
        }

        return new { status = "observed", measured_at = Format(newest.TablespaceMeasuredAt), items = list };
    }
}
