/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's typed wrappers over the command plane (<see cref="EnqueueCommandAsync"/>, <see cref="RunCommandAsync"/>) for
/// operator actions: <c>pause</c>/<c>resume</c> the service (Settings Data Collection toggle), <c>snapshot_now</c> and
/// <c>analyze_now</c> for one server ("Latest Snapshot", Recommendations "Generate now") and fleet-wide <c>purge_now</c>
/// (Collection Health "Purge Now"). Command types match <c>DarlingCommandExecutor.ResolvePlan</c>, and Darling.Tests pin
/// the constants against the executor's cases.
/// <para>Each enqueue is a write, so a read-only <c>viewer</c> seat throws <see cref="ViewerReadOnlyException"/>. Pause/resume
/// only write <c>config_service.paused</c> (the service's reconcile applies it), so a 45s wait is ample.
/// <c>snapshot_now</c> and <c>analyze_now</c> can run a full sweep, so they use the longer <see cref="ImperativeCommandTimeout"/>.
/// <c>snapshot_now</c> runs even while paused (explicit operator intent), so its button stays enabled.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>The control-command types the viewer enqueues (must match the service executor's cases).</summary>
    public const string CommandPause = "pause";
    public const string CommandResume = "resume";
    public const string CommandSnapshotNow = "snapshot_now";
    public const string CommandAnalyzeNow = "analyze_now";
    public const string CommandPurgeNow = "purge_now";

    /// <summary>A full-server snapshot or analysis pass can take longer than a config write's <see
    /// cref="DefaultCommandTimeout"/>, so the imperative per-server commands wait up to three minutes for the
    /// running loop to finish before the UI reports "still running / try again".</summary>
    public static readonly TimeSpan ImperativeCommandTimeout = TimeSpan.FromMinutes(3);

    /// <summary>A pause writes the service row, which an agent change in progress holds until its remote work ends (at most 30 s). The
    /// service waits up to 60 s for it, so the viewer waits 60 s plus the claim's poll and the report (#5632).</summary>
    public static readonly TimeSpan PauseCommandTimeout = TimeSpan.FromSeconds(75);

    /// <summary>Enqueues a <c>pause</c> (service stops collecting on its next reconcile) and waits for the
    /// terminal result. Returns null on timeout. Read-only seats throw <see cref="ViewerReadOnlyException"/>.</summary>
    public Task<CommandResult?> PauseServiceAsync(CancellationToken cancellationToken = default) =>
        RunCommandAsync(CommandPause, targetServerId: null, argsJson: null, RequestedBy(), PauseCommandTimeout, cancellationToken);

    /// <summary>Enqueues a <c>resume</c> (service resumes collecting) and waits for the terminal result.</summary>
    public Task<CommandResult?> ResumeServiceAsync(CancellationToken cancellationToken = default) =>
        RunCommandAsync(CommandResume, targetServerId: null, argsJson: null, RequestedBy(), timeout: null, cancellationToken);

    /// <summary>Enqueues a <c>snapshot_now</c> for one server (run its collectors now, even while paused) and
    /// waits for the terminal result. Returns null on timeout.</summary>
    public Task<CommandResult?> RequestSnapshotNowAsync(int serverId, CancellationToken cancellationToken = default) =>
        RunCommandAsync(CommandSnapshotNow, serverId, argsJson: null, RequestedBy(), ImperativeCommandTimeout, cancellationToken);

    /// <summary>Enqueues a <c>snapshot_now</c> for one server and waits for the terminal result (#6382: the Collection Health tab's "Run all
    /// collectors now" and per-collector "Run now"). <paramref name="collectors"/> null or empty is the run-all form (every enabled
    /// collector); a list runs only those, each even when disabled, the same argument the web's route sends (#5941). Returns null on timeout.</summary>
    public Task<CommandResult?> RequestCollectorRunAsync(int serverId, System.Collections.Generic.IReadOnlyList<string>? collectors, CancellationToken cancellationToken = default) =>
        RunCommandAsync(CommandSnapshotNow, serverId, ViewerCollectorRun.BuildArgs(collectors), RequestedBy(), ImperativeCommandTimeout, cancellationToken);

    /// <summary>Enqueues an <c>analyze_now</c> for one server (force an analysis pass now) and waits for the
    /// terminal result. Returns null on timeout.</summary>
    public Task<CommandResult?> RequestAnalyzeNowAsync(int serverId, CancellationToken cancellationToken = default) =>
        RunCommandAsync(CommandAnalyzeNow, serverId, argsJson: null, RequestedBy(), ImperativeCommandTimeout, cancellationToken);

    /// <summary>Enqueues a <c>purge_now</c> (the retention purge over the shared store) and waits for the terminal result. A
    /// current service starts the purge in the background, paced, and answers at once with <c>started</c> or
    /// <c>alreadyRunning</c> (#4825). An older one runs it inline and answers with the totals. Fleet-wide, so no server id.
    /// <paramref name="customRetentionDays"/>, when set, purges every collector to that horizon instead of the configured
    /// retention. Returns null on timeout. Read-only seats throw <see cref="ViewerReadOnlyException"/>.</summary>
    public Task<CommandResult?> RequestPurgeNowAsync(int? customRetentionDays = null, CancellationToken cancellationToken = default)
    {
        var argsJson = customRetentionDays is int days ? BuildPurgeNowArgs(days) : null;
        return RunCommandAsync(CommandPurgeNow, targetServerId: null, argsJson, RequestedBy(), ImperativeCommandTimeout, cancellationToken);
    }

    /// <summary>
    /// Builds the <c>purge_now</c> <c>args_json</c> carrying a custom retention horizon; the service executor
    /// reads the <c>retention_days</c> key, so the two ends must agree on it. Pure; pinned by Darling.Tests.
    /// </summary>
    public static string BuildPurgeNowArgs(int customRetentionDays) =>
        JsonSerializer.Serialize(new { retention_days = customRetentionDays });

    /// <summary>The audit label stamped on <c>config_command.requested_by</c> — the interactive user + a viewer tag.</summary>
    private static string RequestedBy()
    {
        try
        {
            return $"{Environment.UserName} (viewer)";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return "viewer";
        }
    }
}
