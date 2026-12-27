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
/// Operator actions over the command plane. Command types match <c>DarlingCommandExecutor.ResolvePlan</c>.
/// <para>A read-only <c>viewer</c> seat throws <see cref="ViewerReadOnlyException"/>. <c>snapshot_now</c> and
/// <c>analyze_now</c> use <see cref="ImperativeCommandTimeout"/>. <c>snapshot_now</c> runs even while paused.</para>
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

    /// <summary>Enqueues a <c>pause</c> or <c>resume</c> and returns its command id, so the caller can still follow the command after
    /// <see cref="PollCommandResultAsync"/> stops waiting. Read-only seats throw <see cref="ViewerReadOnlyException"/>.</summary>
    public Task<long> EnqueuePauseAsync(bool pause, CancellationToken cancellationToken = default) =>
        EnqueueCommandAsync(pause ? CommandPause : CommandResume, targetServerId: null, argsJson: null, RequestedBy(), cancellationToken);

    /// <summary>
    /// Follows a command the service was still running when the wait for it ended (#13500): reads it after each <paramref name="delay"/> until it
    /// has finished, then reads the real paused state. A failed read is tried again after the next delay. Ends by <paramref name="delay"/> throwing.
    /// </summary>
    internal static async Task<(CommandResult? Result, bool Paused)> FollowPauseAsync(
        Func<Task<CommandResult?>> readCommand, Func<Task<ServiceConfigRow?>> readState, Func<Task> delay)
    {
        while (true)
        {
            await delay();
            try
            {
                var result = await readCommand();
                if ((result is null || IsTerminal(result.Status)) && await readState() is { } state)
                {
                    return (result, state.Paused);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                ViewerLogger.Warn("SettingsWindow", "The pause command could not be read, trying again: " + ex.Message);
            }
        }
    }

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
