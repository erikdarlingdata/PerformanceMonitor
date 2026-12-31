/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The saved form of an <see cref="RdsLogSource"/> position (#4708): <c>rds|1|&lt;instance&gt;|&lt;marker&gt;|&lt;file&gt;</c>
/// (1 is the format version), under the self-hosted tail's keys (<see cref="PgServerLogTail.ResumeStateKey"/> and
/// <see cref="PgServerLogTail.ResumeStateKeyCsv"/>). The self-hosted value <c>&lt;offset&gt;|&lt;file&gt;</c> starts with a
/// digit, so neither reader takes the other's, and an unrecognised value is ignored, never guessed at.
/// <para>The marker sits before the file name so a bar in a file name cannot break the parse. A value whose instance or marker
/// holds a bar is not saved.</para>
/// </summary>
public static class RdsResumeState
{
    /// <summary>What every saved RDS position starts with: the transport and the format version.</summary>
    public const string Prefix = "rds|1|";

    /// <summary>The <c>collector_state</c> key a position of this kind is kept under: the self-hosted tail's own keys.</summary>
    public static string StateKeyFor(RdsLogSource.LogFileKind kind)
        => kind == RdsLogSource.LogFileKind.Csv ? PgServerLogTail.ResumeStateKeyCsv : PgServerLogTail.ResumeStateKey;

    /// <summary>The saved text for a position, or null when a part is empty or would break the parse.</summary>
    public static string? Format(string? instance, string? marker, string? file)
        => string.IsNullOrEmpty(instance) || string.IsNullOrEmpty(marker) || string.IsNullOrEmpty(file)
            || instance.Contains('|', StringComparison.Ordinal) || marker.Contains('|', StringComparison.Ordinal)
            ? null
            : Prefix + instance + "|" + marker + "|" + file;

    /// <summary>Parses a saved position; false for anything that is not an RDS position of this version.</summary>
    public static bool TryParse(string? value, out string instance, out string marker, out string file)
    {
        instance = marker = file = string.Empty;

        if (string.IsNullOrEmpty(value) || !value.StartsWith(Prefix, StringComparison.Ordinal))
        {
            return false;
        }

        var parts = value[Prefix.Length..].Split('|', 3);

        if (parts.Length != 3 || parts[0].Length == 0 || parts[1].Length == 0 || parts[2].Length == 0)
        {
            return false;
        }

        instance = parts[0];
        marker = parts[1];
        file = parts[2];
        return true;
    }
}

/// <summary>
/// Keeps an <see cref="RdsLogSource"/>'s positions across a restart (#4708) in <c>collect.collector_state</c>, per server and
/// owning collector, under <see cref="PgServerLogTail.ResumeStateKeys"/>.
/// <para><see cref="RestoreAsync"/> loads once per server before its first read and never overwrites a position the source
/// holds, so a late restore cannot move it backwards. A restored file RDS does not list is a missing resume file, an older one
/// is finished first, and another instance's position is not used.</para>
/// <para>Save (<see cref="SaveAsync"/>) only after the rows are stored and <see cref="RdsLogSource.CommitResume"/> ran: a crash
/// in between re-reads the window, and rows dedupe on their identity hashes. A failed load reads as no state and a failed save
/// keeps the older value.</para>
/// </summary>
public sealed class RdsResumeStore
{
    private static readonly RdsLogSource.LogFileKind[] Kinds = { RdsLogSource.LogFileKind.Stderr, RdsLogSource.LogFileKind.Csv };

    private readonly string _collectorName;
    private readonly Func<int, string, CancellationToken, Task<Dictionary<string, string>>> _load;
    private readonly Func<int, string, IReadOnlyDictionary<string, string>, CancellationToken, Task> _save;
    private readonly ConcurrentDictionary<int, bool> _restored = new();

    public RdsResumeStore(
        string collectorName,
        Func<int, string, CancellationToken, Task<Dictionary<string, string>>> load,
        Func<int, string, IReadOnlyDictionary<string, string>, CancellationToken, Task> save)
    {
        _collectorName = collectorName ?? throw new ArgumentNullException(nameof(collectorName));
        _load = load ?? throw new ArgumentNullException(nameof(load));
        _save = save ?? throw new ArgumentNullException(nameof(save));
    }

    /// <summary>
    /// Seeds <paramref name="source"/> with the positions saved for <paramref name="serverId"/>, once per server. A
    /// value that is not an RDS position (a self-hosted marker, an unknown version) is ignored.
    /// </summary>
    public async Task RestoreAsync(RdsLogSource source, int serverId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);

        if (_restored.ContainsKey(serverId))
        {
            return;
        }

        var state = await _load(serverId, _collectorName, cancellationToken);

        foreach (var kind in Kinds)
        {
            if (state.TryGetValue(RdsResumeState.StateKeyFor(kind), out var value)
                && RdsResumeState.TryParse(value, out var instance, out var marker, out var file))
            {
                source.RestorePosition(serverId, kind, instance, file, marker);
            }
        }

        _restored[serverId] = true;
    }

    /// <summary>
    /// Saves the position <paramref name="committed"/> left the source at, for the stderr or csv file. Call it only after the
    /// chunk's rows are stored and <see cref="RdsLogSource.CommitResume"/> has run. Does nothing when the chunk carried no position.
    /// </summary>
    public Task SaveAsync(
        int serverId, RdsLogSource.LogFileKind kind, RdsLogSource.ResumeMarker committed, CancellationToken cancellationToken)
    {
        var position = RdsLogSource.CommittedPosition(committed);

        if (position is null)
        {
            return Task.CompletedTask;
        }

        var value = RdsResumeState.Format(position.Value.Instance, position.Value.Marker, position.Value.File);

        return value is null
            ? Task.CompletedTask
            : _save(
                serverId,
                _collectorName,
                new Dictionary<string, string>(StringComparer.Ordinal) { [RdsResumeState.StateKeyFor(kind)] = value },
                cancellationToken);
    }
}
