/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's live "what is running now" read via the <c>fetch_active_queries</c> command: the service runs the shared
/// collector's DMV query and the viewer polls <c>result_json</c>.
/// <para>Enqueue is a config write, so a read-only <c>viewer</c> seat throws <see cref="ViewerReadOnlyException"/>. The command
/// row is DELETED after its terminal result is read, since rows with inline plan XML can be large.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>The command type the viewer enqueues for a live active-queries fetch (must match the service
    /// executor's <c>fetch_active_queries</c> case — Darling.Tests pin the two ends against each other).</summary>
    public const string CommandFetchActiveQueries = "fetch_active_queries";

    /// <summary>The overall poll budget for a live active-queries fetch. Wider than a config write's
    /// <see cref="DefaultCommandTimeout"/> because the service reads a live DMV snapshot, but above the service's own SQL cap
    /// (<c>DarlingWorker.ActiveQueriesFetchTimeoutSeconds</c>), so the viewer sees the service's real "timed out" outcome
    /// rather than a poll miss.</summary>
    public static readonly TimeSpan ActiveQueriesLiveTimeout = TimeSpan.FromSeconds(60);

    private static readonly JsonSerializerOptions s_activeQueriesResultOptions = new()
    {
        PropertyNameCaseInsensitive = true,
    };

    /// <summary>
    /// Enqueues a <c>fetch_active_queries</c> for one server, polls for its terminal result, deletes the command row, and maps
    /// the outcome to an <see cref="ActiveQueriesLiveResult"/>. A read-only seat throws <see cref="ViewerReadOnlyException"/>
    /// from the enqueue. Returns <see cref="ActiveQueriesLiveStatus.TimedOut"/> when the service does not report within the budget.
    /// </summary>
    public async Task<ActiveQueriesLiveResult> RequestActiveQueriesLiveAsync(
        int serverId, CancellationToken cancellationToken = default)
    {
        var commandId = await EnqueueCommandAsync(CommandFetchActiveQueries, serverId, argsJson: null, RequestedBy(), cancellationToken);
        var result = await PollCommandResultAsync(commandId, ActiveQueriesLiveTimeout, cancellationToken);

        if (result is not null)
        {
            try
            {
                await DeleteCommandAsync(commandId, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* The rows-bearing row could not be cleaned up now; the service-side reaper is the backstop.
                   Never let cleanup hide the snapshot the user is waiting on. */
            }
        }

        return ParseActiveQueriesLiveResult(result);
    }

    /// <summary>
    /// Maps a polled command result to an <see cref="ActiveQueriesLiveResult"/> (pure): a null poll is
    /// <see cref="ActiveQueriesLiveStatus.TimedOut"/>, a <c>succeeded</c> row yields the rows in <c>result_json</c> (empty when
    /// nothing runs), a <c>failed</c> row is <see cref="ActiveQueriesLiveStatus.Failed"/> with the service's message.
    /// </summary>
    public static ActiveQueriesLiveResult ParseActiveQueriesLiveResult(CommandResult? result)
    {
        if (result is null)
        {
            return new ActiveQueriesLiveResult(ActiveQueriesLiveStatus.TimedOut, new List<ViewerQuerySnapshotRow>(),
                "The service did not return the live active queries in time. It may still be reading. Try again.");
        }

        if (result.Status == StatusSucceeded)
        {
            return new ActiveQueriesLiveResult(
                ActiveQueriesLiveStatus.Fetched, DeserializeActiveQueriesRows(result.ResultJson),
                ReadStringField(result.ResultJson, "note") is { Length: > 0 } note ? note : null)
            {
                FetchedAtUtc = DateTime.TryParse(ReadStringField(result.ResultJson, "fetchedAtUtc"), CultureInfo.InvariantCulture,
                    DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var fetchedAt) ? fetchedAt : null,
            };
        }

        /* ReadStringField lives in the LivePlan partial of this same class. */
        var error = ReadStringField(result.ResultJson, "error");
        return new ActiveQueriesLiveResult(ActiveQueriesLiveStatus.Failed, new List<ViewerQuerySnapshotRow>(),
            !string.IsNullOrEmpty(error) ? error
            : !string.IsNullOrEmpty(result.ResultStatus) ? result.ResultStatus
            : "The service could not read the live active queries.");
    }

    /// <summary>
    /// #7573: the live read runs the collector's own query, which keeps the monitor's other sessions, so the Current Active Queries
    /// list follows the Active Queries page's Monitor statements switch: left out unless <paramref name="includeMonitor"/> asks, by
    /// the same program-name prefix rule (<see cref="PerformanceMonitor.Common.MonitorApplicationNames"/>). A row with no program
    /// name is never hidden.
    /// </summary>
    public static List<ViewerQuerySnapshotRow> LeaveOutMonitorRows(IReadOnlyList<ViewerQuerySnapshotRow> rows, bool includeMonitor)
    {
        ArgumentNullException.ThrowIfNull(rows);
        if (includeMonitor)
        {
            return new List<ViewerQuerySnapshotRow>(rows);
        }

        var kept = new List<ViewerQuerySnapshotRow>(rows.Count);
        foreach (var row in rows)
        {
            if (!PerformanceMonitor.Common.MonitorApplicationNames.MatchesSqlProgramNamePattern(row.ProgramName))
            {
                kept.Add(row);
            }
        }

        return kept;
    }

    /// <summary>
    /// The rows and the status line of Current Active Queries for one finished read (#13644): the Monitor statements switch first, then
    /// the picked databases by exact name, as the stored grid's <c>database_name = ANY</c> matches them (#13444). <paramref name="notRead"/> names
    /// the databases of an Azure SQL Database server the read has no rows of (#13661).
    /// </summary>
    public static (List<ViewerQuerySnapshotRow> Rows, string Line) CurrentActiveQueriesView(
        IReadOnlyList<ViewerQuerySnapshotRow> rows, bool includeMonitor, IReadOnlyList<string>? databaseNames, string stamp, string? notRead = null)
    {
        var kept = LeaveOutMonitorRows(rows, includeMonitor);
        var monitorNote = kept.Count < rows.Count ? " The monitor's own statements are left out." : "";
        var shown = databaseNames is { Count: > 0 }
            ? kept.FindAll(r => databaseNames.Contains(r.DatabaseName, StringComparer.Ordinal))
            : kept;
        var databaseNote = shown.Count < kept.Count ? " Requests in other databases are left out." : "";
        var line = shown.Count > 0 ? $"{CountText.Plural(shown.Count, "running request")} as of {stamp}."
            : databaseNote.Length > 0 ? $"No user requests running in the picked databases as of {stamp}."
            : $"No user requests running as of {stamp}.";
        return (shown, line + (notRead is null ? "" : " " + notRead) + databaseNote + monitorNote);
    }

    /// <summary>
    /// Parses the <c>fetch_active_queries</c> <c>result_json</c> (from the service's <c>ActiveQueriesLivePayload.Serialize</c>) into
    /// the same <see cref="ViewerQuerySnapshotRow"/> model the stored Active Queries grid binds. Each row's
    /// <see cref="ViewerQuerySnapshotRow.CollectionTime"/> is the payload's <c>fetchedAtUtc</c>, since the DMV row has no capture
    /// timestamp. Malformed or empty JSON gives an empty list and never throws.
    /// </summary>
    private static List<ViewerQuerySnapshotRow> DeserializeActiveQueriesRows(string? json)
    {
        var rows = new List<ViewerQuerySnapshotRow>();
        if (string.IsNullOrWhiteSpace(json))
        {
            return rows;
        }

        ActiveQueriesResultDto? dto;
        try
        {
            dto = JsonSerializer.Deserialize<ActiveQueriesResultDto>(json, s_activeQueriesResultOptions);
        }
        catch (JsonException)
        {
            return rows;
        }

        if (dto?.Rows is null)
        {
            return rows;
        }

        var fetchedAt = dto.FetchedAtUtc ?? DateTime.MinValue;
        foreach (var r in dto.Rows)
        {
            rows.Add(new ViewerQuerySnapshotRow
            {
                SessionId = r.SessionId,
                DatabaseName = r.DatabaseName ?? "",
                ElapsedTimeFormatted = PerformanceMonitor.Common.ElapsedTimeText.WithoutZeroDays(r.ElapsedTimeFormatted),
                QueryText = r.QueryText ?? "",
                Status = r.Status ?? "",
                BlockingSessionId = r.BlockingSessionId,
                WaitType = r.WaitType ?? "",
                WaitTimeMs = r.WaitTimeMs,
                WaitResource = r.WaitResource ?? "",
                CpuTimeMs = r.CpuTimeMs,
                TotalElapsedTimeMs = r.TotalElapsedTimeMs,
                Reads = r.Reads,
                Writes = r.Writes,
                LogicalReads = r.LogicalReads,
                GrantedQueryMemoryGb = r.GrantedQueryMemoryGb,
                TransactionIsolationLevel = r.TransactionIsolationLevel ?? "",
                Dop = r.Dop,
                ParallelWorkerCount = r.ParallelWorkerCount,
                QueryPlan = r.QueryPlan,
                LiveQueryPlan = r.LiveQueryPlan,
                /* #4239: HasQueryPlan/HasLiveQueryPlan are now independent flags (no longer computed from
                   QueryPlan/LiveQueryPlan), so the live path — the only place a snapshot row carries plan XML
                   in-row — must set them explicitly here from that same in-row plan. */
                HasQueryPlan = !string.IsNullOrEmpty(r.QueryPlan),
                HasLiveQueryPlan = !string.IsNullOrEmpty(r.LiveQueryPlan),
                CollectionTime = fetchedAt,
                LoginName = r.LoginName ?? "",
                HostName = r.HostName ?? "",
                ProgramName = r.ProgramName ?? "",
                OpenTransactionCount = r.OpenTransactionCount,
                PercentComplete = r.PercentComplete,
                QueryHash = r.QueryHash ?? "",
                RequestedMemoryMb = r.RequestedMemoryMb ?? 0,
                UsedMemoryMb = r.UsedMemoryMb ?? 0,
                MaxUsedMemoryMb = r.MaxUsedMemoryMb ?? 0,
                TempdbCurrentMb = r.TempdbCurrentMb ?? 0,
                TempdbAllocationsMb = r.TempdbAllocationsMb ?? 0,
                TranLogUsedMb = r.TranLogUsedMb ?? 0,
                TranStartTime = r.TranStartTime,
                RequestId = r.RequestId,
            });
        }

        return rows;
    }

    /// <summary>The wire shape of a <c>fetch_active_queries</c> <c>result_json</c> — the service serializes
    /// <c>QuerySnapshotsCollector.Row</c>s whole; the property names below mirror that row (matched
    /// case-insensitively), so the round-trip test guards the two ends against drift.</summary>
    private sealed class ActiveQueriesResultDto
    {
        public bool Success { get; set; }
        public DateTime? FetchedAtUtc { get; set; }
        public List<ActiveQueryRowDto>? Rows { get; set; }
    }

    private sealed class ActiveQueryRowDto
    {
        public int SessionId { get; set; }
        public string? DatabaseName { get; set; }
        public string? ElapsedTimeFormatted { get; set; }
        public string? QueryText { get; set; }
        public string? QueryPlan { get; set; }
        public string? LiveQueryPlan { get; set; }
        public string? Status { get; set; }
        public int BlockingSessionId { get; set; }
        public string? WaitType { get; set; }
        public long WaitTimeMs { get; set; }
        public string? WaitResource { get; set; }
        public long CpuTimeMs { get; set; }
        public long TotalElapsedTimeMs { get; set; }
        public long Reads { get; set; }
        public long Writes { get; set; }
        public long LogicalReads { get; set; }
        public double GrantedQueryMemoryGb { get; set; }
        public string? TransactionIsolationLevel { get; set; }
        public int Dop { get; set; }
        public int ParallelWorkerCount { get; set; }
        public string? LoginName { get; set; }
        public string? HostName { get; set; }
        public string? ProgramName { get; set; }
        public int OpenTransactionCount { get; set; }
        public decimal PercentComplete { get; set; }
        public string? QueryHash { get; set; }
        public double? RequestedMemoryMb { get; set; }
        public double? UsedMemoryMb { get; set; }
        public double? MaxUsedMemoryMb { get; set; }
        public double? TempdbCurrentMb { get; set; }
        public double? TempdbAllocationsMb { get; set; }
        public double? TranLogUsedMb { get; set; }
        public DateTime? TranStartTime { get; set; }
        public int RequestId { get; set; }
    }
}

/// <summary>The terminal state of a live active-queries fetch — the viewer's Current Active Queries handler switches on it.</summary>
public enum ActiveQueriesLiveStatus
{
    /// <summary>The live snapshot was read (Rows may be empty when nothing is running).</summary>
    Fetched,

    /// <summary>The service reported a failure (server not connected, connect / SQL / permission error).</summary>
    Failed,

    /// <summary>The service did not report a terminal result within the poll budget.</summary>
    TimedOut,
}

/// <summary>A live active-queries fetch's outcome: the running-request rows on success, with a message when some
/// databases were not read (#13661), else a message to surface.</summary>
public sealed record ActiveQueriesLiveResult(ActiveQueriesLiveStatus Status, List<ViewerQuerySnapshotRow> Rows, string? Message)
{
    /// <summary>When the service read the server (UTC, #13662). Null when its answer has no time.</summary>
    public DateTime? FetchedAtUtc { get; init; }
}
