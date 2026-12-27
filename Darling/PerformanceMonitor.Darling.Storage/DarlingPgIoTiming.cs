/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The target's <c>track_io_timing</c>, or <c>track_wal_io_timing</c>, over a window, from the settings snapshots <c>get_pg_server_config_changes</c> reads (#13450).
/// <para>A snapshot proves the value at its own time only. Two equal neighbours are taken to hold between them, and two that differ leave
/// that time undecided. The newest snapshot speaks for the time after it, up to <see cref="DarlingPgServerConfigReader.BaselineReach"/>.</para>
/// <para><c>track_io_timing</c> governs every object of <c>pg_stat_io</c> but <c>wal</c>. That one and the sync time of <c>pg_stat_wal</c> follow <c>track_wal_io_timing</c>.</para>
/// </summary>
public sealed class DarlingPgIoTiming
{
    public const string TrackIoTiming = "track_io_timing";
    public const string TrackWalIoTiming = "track_wal_io_timing";

    /// <summary>A snapshot at the edge of a run of equal values.</summary>
    public readonly record struct Snapshot(DateTime TimeUtc, bool On);

    /// <summary>A stretch in which a recorded time counts.</summary>
    public readonly record struct TimedSpan(DateTime FromUtc, DateTime ToUtc);

    /// <summary>The first and last snapshot of each run of equal values, oldest first. $1 server_id, $2/$3 window, $4/$5 how far before and
    /// after it a neighbouring snapshot is looked for (naive UTC), $6 the setting. The row filters are <see cref="DarlingPgServerConfigReader.ConfigChangesSql"/>'s.</summary>
    public const string SettingRunsSql = """
        WITH seen AS (
            SELECT
                c.collection_time,
                lower(c.setting) = 'on' AS is_on
            FROM pg_server_config AS c
            WHERE c.server_id = $1
            AND   c.name = $6
            AND   c.setting IS NOT NULL
            AND   c.collection_time >= $4
            AND   c.collection_time <= $5
            AND   c.collection_time >= coalesce((
                      SELECT max(b.collection_time)
                      FROM pg_server_config AS b
                      WHERE b.server_id = $1
                      AND   b.collection_time <= $2
                      AND   b.collection_time >= $4), $2)
            AND   c.collection_time <= coalesce((
                      SELECT min(a.collection_time)
                      FROM pg_server_config AS a
                      WHERE a.server_id = $1
                      AND   a.collection_time >= $3
                      AND   a.collection_time <= $5), $3)
            AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
            AND   c.database_name IS NULL
            AND   c.role_name IS NULL
            AND   NOT (coalesce(c.source, '') = 'database' AND c.vartype IS NULL)
            /* Beside a second ALTER ROLE ALL row, an older snapshot can hold the collector's own value, which says nothing of the server's. */
            AND   NOT (coalesce(c.source, '') IN ('database', 'user', 'database user')
                       AND EXISTS (
                           SELECT 1
                           FROM pg_server_config AS second
                           WHERE second.server_id = $1
                           AND   second.collection_time = c.collection_time
                           AND   second.name = $6
                           AND   second.database_name IS NULL
                           AND   second.role_name IS NULL
                           AND   second.source = 'database'
                           AND   second.vartype IS NULL))
        ),
        neighbours AS (
            SELECT
                collection_time,
                is_on,
                LAG(is_on)  OVER (ORDER BY collection_time) AS before_on,
                LEAD(is_on) OVER (ORDER BY collection_time) AS after_on
            FROM seen
        )
        SELECT collection_time, is_on
        FROM neighbours
        WHERE before_on IS DISTINCT FROM is_on
        OR    after_on  IS DISTINCT FROM is_on
        ORDER BY collection_time
        """;

    /// <summary>The changes among $2/$3 (settings snapshot before and after, naive UTC) with a step to another node in them, by the I/O samples of
    /// server $1 (<see cref="PostmasterRestart.OtherNodeByStatsResetSql"/>, #13645). A day on each side finds the samples around a long outage.</summary>
    public const string OtherNodeChangesSql = $"""
        SELECT change.after_time
        FROM unnest($2::timestamp[], $3::timestamp[]) AS change(after_time, seen_time)
        WHERE EXISTS (
            SELECT 1
            FROM (
                SELECT
                    collection_time,
                    LAG(collection_time) OVER series AS previous_time,
                    {PostmasterRestart.OtherNodeByStatsResetSql} AS other_node
                FROM (
                    SELECT i.collection_time, max(i.stats_reset) AS stats_reset
                    FROM pg_io_stats AS i
                    WHERE i.server_id = $1
                    AND   i.collection_time >= change.after_time - interval '1 day'
                    AND   i.collection_time <= change.seen_time + interval '1 day'
                    GROUP BY i.collection_time
                ) AS samples
                WINDOW series AS (ORDER BY collection_time)
            ) AS steps
            WHERE steps.other_node
            AND   steps.previous_time < change.seen_time
            AND   steps.collection_time > change.after_time)
        """;

    /// <summary>The filter over the bound <see cref="TimedSpans"/> (<c>span</c>) for one step: all of it lies inside a stretch, else a change
    /// could lie in it. The statement supplies <c>previous_time</c> and <c>collection_time</c>.</summary>
    public const string StepInSpanSql = "previous_time   >= span.from_time AND collection_time <= span.to_time";

    private readonly IReadOnlyList<Snapshot> _snapshots;
    private readonly string _setting;
    private readonly bool _readFailed;
    private readonly bool _otherNodesReadFailed;
    private readonly HashSet<DateTime> _otherNodeAfter;

    /// <param name="snapshots">The edges of the runs of equal values, oldest first.</param>
    /// <param name="setting">The setting they are of.</param>
    /// <param name="otherNodeAfter">The last snapshot before each change that another node took over in, when the caller read them.</param>
    /// <param name="readFailed">True when the history could not be read.</param>
    /// <param name="otherNodesReadFailed">True when it is not known which changes another node took over in.</param>
    public DarlingPgIoTiming(IReadOnlyList<Snapshot> snapshots, string setting = TrackIoTiming, IEnumerable<DateTime>? otherNodeAfter = null, bool readFailed = false,
        bool otherNodesReadFailed = false)
    {
        ArgumentNullException.ThrowIfNull(snapshots);
        _snapshots = snapshots;
        _setting = setting;
        _otherNodeAfter = [.. otherNodeAfter ?? []];
        _readFailed = readFailed;
        _otherNodesReadFailed = otherNodesReadFailed;
    }

    /// <summary>The history whose read failed: every part of the time is not known, and <see cref="Summary.ReadFailed"/> says why.</summary>
    public static DarlingPgIoTiming Unread(string setting = TrackIoTiming) => new([], setting, readFailed: true);

    /// <summary><see cref="ReadAsync(NpgsqlDataSource, int, DateTime, DateTime, CancellationToken)"/> for a caller that has rows to show
    /// without it: <see cref="Unread"/> when the read fails. When only the read of the nodes fails, the history stands and
    /// <see cref="PgIoTimingText.Change.OtherNode"/> is null.</summary>
    public static Task<DarlingPgIoTiming> ReadOrUnreadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, Action<Exception> onFailure, CancellationToken cancellationToken = default) =>
        ExplainingRead.OrElseAsync(ct => ReadAsync(postgres, serverId, startUtc, endUtc, onFailure, ct), Unread(), onFailure, cancellationToken);

    public static Task<DarlingPgIoTiming> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        ReadAsync(postgres, serverId, startUtc, endUtc, onNodesFailure: null, cancellationToken);

    private static async Task<DarlingPgIoTiming> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, Action<Exception>? onNodesFailure, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(SettingRunsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        var history = await ReadAsync(command, TrackIoTiming, serverId, startUtc, endUtc, cancellationToken);
        var changes = Enumerable.Range(1, Math.Max(history._snapshots.Count - 1, 0))
            .Where(i => history._snapshots[i - 1].On != history._snapshots[i].On)
            .Select(i => (After: history._snapshots[i - 1].TimeUtc, Seen: history._snapshots[i].TimeUtc)).ToList();
        if (changes.Count == 0)
        {
            return history;
        }

        var otherNodeAfter = onNodesFailure is null
            ? await ReadOtherNodesAsync(postgres, serverId, changes, cancellationToken)
            : await ExplainingRead.OrElseAsync<List<DateTime>?>(async ct => await ReadOtherNodesAsync(postgres, serverId, changes, ct), null, onNodesFailure, cancellationToken);
        return new DarlingPgIoTiming(history._snapshots, TrackIoTiming, otherNodeAfter, otherNodesReadFailed: otherNodeAfter is null);
    }

    private static async Task<List<DateTime>> ReadOtherNodesAsync(
        NpgsqlDataSource postgres, int serverId, List<(DateTime After, DateTime Seen)> changes, CancellationToken cancellationToken)
    {
        await using var nodes = postgres.CreateCommand(OtherNodeChangesSql);
        nodes.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        nodes.Parameters.AddWithValue(serverId);
        nodes.Parameters.AddWithValue(changes.Select(c => DateTime.SpecifyKind(c.After, DateTimeKind.Unspecified)).ToArray());
        nodes.Parameters.AddWithValue(changes.Select(c => DateTime.SpecifyKind(c.Seen, DateTimeKind.Unspecified)).ToArray());
        var otherNodeAfter = new List<DateTime>();
        await using var reader = await nodes.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            otherNodeAfter.Add(reader.GetDateTime(0));
        }

        return otherNodeAfter;
    }

    /// <summary>The same read of <paramref name="setting"/> on a caller's open connection, with its deadline.</summary>
    public static async Task<DarlingPgIoTiming> ReadAsync(
        NpgsqlConnection connection, int commandTimeoutSeconds, string setting, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = new NpgsqlCommand(SettingRunsSql, connection) { CommandTimeout = commandTimeoutSeconds };
        return await ReadAsync(command, setting, serverId, startUtc, endUtc, cancellationToken);
    }

    private static async Task<DarlingPgIoTiming> ReadAsync(
        NpgsqlCommand command, string setting, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var start = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified);
        var end = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(end);
        command.Parameters.AddWithValue(start - DarlingPgServerConfigReader.BaselineReach);
        command.Parameters.AddWithValue(end + DarlingPgServerConfigReader.BaselineReach);
        command.Parameters.AddWithValue(setting);
        var snapshots = new List<Snapshot>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            snapshots.Add(new Snapshot(reader.GetDateTime(0), reader.GetBoolean(1)));
        }

        return new DarlingPgIoTiming(snapshots, setting);
    }

    private DateTime KnownToUtc => _snapshots[^1].TimeUtc + DarlingPgServerConfigReader.BaselineReach;

    /// <summary>The runs of snapshots with timing on, each from its first to its last snapshot.</summary>
    private IEnumerable<(int First, int Last)> OnRuns()
    {
        var first = 0;
        for (var i = 0; i < _snapshots.Count; i++)
        {
            if (i < _snapshots.Count - 1 && _snapshots[i + 1].On == _snapshots[i].On)
            {
                continue;
            }

            if (_snapshots[i].On)
            {
                yield return (first, i);
            }

            first = i + 1;
        }
    }

    /// <summary>The stretches in which a recorded time counts: where timing was on, and where the setting is not known. A time above zero
    /// proves there that the server took it. Open ends are <see cref="DateTime.MinValue"/> and <see cref="DateTime.MaxValue"/>.</summary>
    public IReadOnlyList<TimedSpan> TimedSpans()
    {
        if (_snapshots.Count == 0)
        {
            return [new TimedSpan(DateTime.MinValue, DateTime.MaxValue)];
        }

        var last = _snapshots.Count - 1;
        var spans = OnRuns().Select(r => new TimedSpan(
            r.First == 0 ? DateTime.MinValue : _snapshots[r.First].TimeUtc,
            r.Last == last ? DateTime.MaxValue : _snapshots[r.Last].TimeUtc)).ToList();
        if (!_snapshots[0].On)
        {
            spans.Add(new TimedSpan(DateTime.MinValue, _snapshots[0].TimeUtc));
        }

        if (!_snapshots[last].On)
        {
            spans.Add(new TimedSpan(KnownToUtc, DateTime.MaxValue));
        }

        return spans;
    }

    /// <summary>Binds <see cref="TimedSpans"/> as the next two parameters: their starts and their ends, both <c>timestamp[]</c>.</summary>
    public void AddTimedSpans(NpgsqlParameterCollection parameters)
    {
        ArgumentNullException.ThrowIfNull(parameters);
        var spans = TimedSpans();
        parameters.AddWithValue(spans.Select(s => DateTime.SpecifyKind(s.FromUtc, DateTimeKind.Unspecified)).ToArray());
        parameters.AddWithValue(spans.Select(s => DateTime.SpecifyKind(s.ToUtc, DateTimeKind.Unspecified)).ToArray());
    }

    /// <summary>What the history says about the time from <paramref name="fromUtc"/> to <paramref name="toUtc"/>.</summary>
    public Summary Over(DateTime fromUtc, DateTime toUtc)
    {
        if (_snapshots.Count == 0 || _snapshots[0].TimeUtc >= toUtc || KnownToUtc <= fromUtc)
        {
            return Summary.Unknown with { Setting = _setting, ReadFailed = _readFailed };
        }

        var changes = new List<PgIoTimingText.Change>();
        for (var i = 1; i < _snapshots.Count; i++)
        {
            var (before, after) = (_snapshots[i - 1], _snapshots[i]);
            if (before.On != after.On && before.TimeUtc < toUtc && after.TimeUtc > fromUtc)
            {
                changes.Add(new PgIoTimingText.Change(before.TimeUtc, after.TimeUtc, after.On,
                    _otherNodesReadFailed ? null : _otherNodeAfter.Contains(before.TimeUtc)));
            }
        }

        return new Summary(
            Known: true,
            On: _snapshots.LastOrDefault(s => s.TimeUtc <= toUtc).On,
            EverOn: OnRuns().Any(r => _snapshots[r.First].TimeUtc < toUtc
                && (r.Last == _snapshots.Count - 1 ? KnownToUtc : _snapshots[r.Last].TimeUtc) > fromUtc),
            Changes: changes,
            UnknownBeforeUtc: _snapshots[0].TimeUtc > fromUtc ? _snapshots[0].TimeUtc : null,
            UnknownAfterUtc: KnownToUtc < toUtc ? KnownToUtc : null,
            Setting: _setting);
    }

    /// <param name="Known">False when no snapshot speaks for any part of the time asked about.</param>
    /// <param name="On">The newest value at the end of it.</param>
    /// <param name="EverOn">A snapshot says that timing was on for some part of it.</param>
    /// <param name="Changes">Oldest first.</param>
    /// <param name="UnknownBeforeUtc">The first snapshot, when the time asked about starts before it.</param>
    /// <param name="UnknownAfterUtc">Where the newest snapshot stops speaking, when the time asked about ends after it.</param>
    /// <param name="Setting">The name its sentences give the setting.</param>
    /// <param name="ReadFailed">Not known because the settings history could not be read, not because nothing was collected.</param>
    public sealed record Summary(
        bool Known, bool On, bool EverOn, IReadOnlyList<PgIoTimingText.Change> Changes, DateTime? UnknownBeforeUtc, DateTime? UnknownAfterUtc,
        string Setting = TrackIoTiming, bool ReadFailed = false)
    {
        public static Summary Unknown { get; } = new(false, false, false, Array.Empty<PgIoTimingText.Change>(), null, null);

        /// <summary>Some part of the time, or all of it, has no known setting.</summary>
        public bool HasUnknownPart => !Known || UnknownBeforeUtc is not null || UnknownAfterUtc is not null;

        /// <summary>For figures summed over the whole time: null when not known, and true only when timing was on without a change.</summary>
        public bool? OnThroughout => Known ? On && Changes.Count == 0 : null;

        /// <summary>When the setting changed, or null when it did not.</summary>
        public string? ChangeSentence(Func<DateTime, string> formatTime) =>
            PgIoTimingText.ChangeSentence(Setting, Changes, Changes.Count, formatTime);

        /// <summary>Which part of the time has no known setting, or null when all of it has one.</summary>
        public string? UnknownSentence(Func<DateTime, string> formatTime) =>
            Known
                ? PgIoTimingText.UnknownPartSentence(Setting, UnknownBeforeUtc, UnknownAfterUtc, formatTime)
                : ReadFailed ? PgIoTimingText.UnreadSentence(Setting)
                : PgIoTimingText.UnknownSentence(Setting);
    }
}
