/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The simple least-recently-used (SLRU) caches of a PostgreSQL server (#12136): <c>pg_stat_slru</c>, PostgreSQL 13 and later, one row per
/// cache. The caches hold transaction status (<c>Xact</c>), subtransaction parents (<c>Subtrans</c>), multixact members and offsets,
/// commit timestamps, <c>Notify</c> and <c>Serial</c>. A high read share on <c>Subtrans</c> is the signature of a transaction that overflowed its
/// 64 subtransaction slots, and on the multixact caches of many sessions locking the same rows. Before this the only trace of either was an LWLock
/// wait with no cache-miss evidence.
///
/// <para><b>Stored on change (#12302).</b> A cache's row is stored when one of its seven counters, its <c>stats_reset</c> or its <c>postmaster_start_time</c>
/// differs from the last row stored for it, when it is the first sample of the cache since the service started, when the cache has no stored row, and when
/// its last stored row is <see cref="RefreshHours"/> old. Otherwise no row is stored, and the run is still a successful run in <c>collection_log</c>. The last
/// stored sample of each cache is carried in the collector's state (<see cref="LastStoredStateKey"/>), the same mechanism the wait sampler's tally uses.</para>
///
/// <para><b>Stored cumulative, differenced when read.</b> Every counter is cumulative since the row's own <c>stats_reset</c>, which is stored on
/// each row because <c>pg_stat_reset_slru</c> resets one cache at a time. The read compares the stamp row to row per cache and leaves out the
/// interval a reset (or a restart, which zeroes the counters, or a move to another instance, which the stored <c>postmaster_start_time</c> shows) falls in, so a reset never reads as a negative delta or as pressure. A cache the
/// server has not named yet is absent, never zero.</para>
///
/// <para>The view has the same nine columns on 13 through 18. PostgreSQL 17 made the cache sizes settable (<c>subtransaction_buffers</c> and its
/// siblings), which the advice reads from the config snapshot. Readable by <c>pg_monitor</c> (the view has no privilege gate beyond that).</para>
/// </summary>
public sealed class PgSlruStatsCollector : PostgresCollectorDefinitionBase<PgSlruStatsCollector.Row>
{
    public static PgSlruStatsCollector Instance { get; } = new();

    private PgSlruStatsCollector()
    {
    }

    /// <param name="Name">The cache name as the server reports it.</param>
    /// <param name="StatsReset">When this cache's counters were last reset, naive UTC. NULL when never reset.</param>
    /// <param name="PostmasterStartTime"><c>pg_postmaster_start_time()</c>, naive UTC: which instance produced the row. A failover or a re-point of the same target to another
    /// instance moves it, and the read leaves that interval out even when <c>stats_reset</c> is NULL or equal on both (#12136, review).</param>
    public readonly record struct Row(
        string Name,
        long? BlksZeroed,
        long? BlksHit,
        long? BlksRead,
        long? BlksWritten,
        long? BlksExists,
        long? Flushes,
        long? Truncates,
        DateTime? StatsReset,
        DateTime? PostmasterStartTime);

    /// <summary>The first major that has <c>pg_stat_slru</c>.</summary>
    public const int FirstMajor = 13;

    /// <summary>The state key holding the last STORED sample of each cache (#12302): one line per cache, tab-separated, an empty field is NULL.</summary>
    public const string LastStoredStateKey = "last_stored";

    /// <summary>The state key holding the token of the service run that last stored a sample (#12302). A token other than this run's is the first sample since a service start.</summary>
    public const string ServiceRunStateKey = "service_run";

    /// <summary>Hours after which a cache's row is stored again with equal counters (#12302). Must stay well inside <c>PgSlruStatsTable.LookbackHours</c>, so a quiet cache always has a stored row for the readers to start from.</summary>
    public const int RefreshHours = 6;

    /// <summary>One token per process, so the first sample of every cache after a service start is stored (#12302).</summary>
    internal static string ServiceRunToken { get; } = Guid.NewGuid().ToString("N");

    internal static string BuildQueryText() => @"
SELECT
    s.name::text                             AS name,
    s.blks_zeroed::bigint                    AS blks_zeroed,
    s.blks_hit::bigint                       AS blks_hit,
    s.blks_read::bigint                      AS blks_read,
    s.blks_written::bigint                   AS blks_written,
    s.blks_exists::bigint                    AS blks_exists,
    s.flushes::bigint                        AS flushes,
    s.truncates::bigint                      AS truncates,
    (s.stats_reset AT TIME ZONE 'UTC')       AS stats_reset,
    (pg_catalog.pg_postmaster_start_time() AT TIME ZONE 'UTC') AS postmaster_start_time
FROM pg_catalog.pg_stat_slru AS s
ORDER BY s.name";

    public override string Name => "pg_slru_stats";

    public override string TargetTable => "pg_slru_stats";

    /// <summary>A plain table: up to eight caches, each stored when it changes plus a refresh row every <see cref="RefreshHours"/> and one after each service start, so a quiet cache holds a few rows a day over the 30 day retention (#12136, #12302).</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling only: Lite has no PostgreSQL targets (#12136).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>PostgreSQL 13 and later. Below that the view does not exist, and the read says "not collected on this major" instead of an empty window.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => target.PostgresMajorVersion >= FirstMajor;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(BuildQueryText());

    /// <summary>The last stored sample of each cache and the service run token travel in the host's per-target collector state (#12302).</summary>
    public override IReadOnlyList<string> StateKeys { get; } = new[] { LastStoredStateKey, ServiceRunStateKey };

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("name", CollectorColumnType.Varchar),
        new CollectorColumn("blks_zeroed", CollectorColumnType.BigInt),
        new CollectorColumn("blks_hit", CollectorColumnType.BigInt),
        new CollectorColumn("blks_read", CollectorColumnType.BigInt),
        new CollectorColumn("blks_written", CollectorColumnType.BigInt),
        new CollectorColumn("blks_exists", CollectorColumnType.BigInt),
        new CollectorColumn("flushes", CollectorColumnType.BigInt),
        new CollectorColumn("truncates", CollectorColumnType.BigInt),
        new CollectorColumn("stats_reset", CollectorColumnType.Timestamp),
        new CollectorColumn("postmaster_start_time", CollectorColumnType.Timestamp),
    };

    /// <summary>The caches that changed, or are due a first or refresh row (#12302). The state it leaves in <c>PendingState</c> is saved by the host once the rows are written.</summary>
    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var read = await ReadAllAsync(reader, cancellationToken);
        return SelectChanged(read, context.State, context.CollectionTime, ServiceRunToken, context.PendingState);
    }

    /// <summary>Every cache the server reports, stored or not.</summary>
    private static async ValueTask<List<Row>> ReadAllAsync(DbDataReader reader, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                Name: reader.GetString(0),
                BlksZeroed: Long(reader, 1),
                BlksHit: Long(reader, 2),
                BlksRead: Long(reader, 3),
                BlksWritten: Long(reader, 4),
                BlksExists: Long(reader, 5),
                Flushes: Long(reader, 6),
                Truncates: Long(reader, 7),
                StatsReset: reader.IsDBNull(8) ? null : reader.GetDateTime(8),
                PostmasterStartTime: reader.IsDBNull(9) ? null : reader.GetDateTime(9)));
        }

        return rows;

        static long? Long(DbDataReader r, int ordinal) => r.IsDBNull(ordinal) ? null : r.GetInt64(ordinal);
    }

    /// <summary>
    /// The rows to store and, in <paramref name="pendingState"/>, the state to save with them (#12302). A cache is stored when it has no last stored sample, when the
    /// service run is not the one that stored it, when any column of its row differs (a NULL against a number is a difference), or when its last stored row is
    /// <see cref="RefreshHours"/> old or newer than <paramref name="collectionTime"/>. State that does not parse reads as no last sample, which stores the cache.
    /// </summary>
    internal static List<Row> SelectChanged(
        IReadOnlyList<Row> read,
        IReadOnlyDictionary<string, string> state,
        DateTime collectionTime,
        string serviceRunToken,
        IDictionary<string, string> pendingState)
    {
        var firstSinceStart = !state.TryGetValue(ServiceRunStateKey, out var carriedToken)
            || !string.Equals(carriedToken, serviceRunToken, StringComparison.Ordinal);
        var last = ParseLastStored(state.TryGetValue(LastStoredStateKey, out var text) ? text : null);
        var at = DateTime.SpecifyKind(collectionTime, DateTimeKind.Utc);
        var stored = new List<Row>();
        var next = new Dictionary<string, StoredSample>(StringComparer.Ordinal);

        foreach (var row in read)
        {
            if (firstSinceStart || !last.TryGetValue(row.Name, out var prior) || row != prior.Row || IsDueRefresh(prior.At, at))
            {
                stored.Add(row);
                next[row.Name] = new StoredSample(at, row);
            }
            else
            {
                next[row.Name] = prior;
            }
        }

        if (stored.Count > 0)
        {
            pendingState[LastStoredStateKey] = SerializeLastStored(next);
        }

        if (firstSinceStart)
        {
            pendingState[ServiceRunStateKey] = serviceRunToken;
        }

        return stored;
    }

    private static bool IsDueRefresh(DateTime storedAt, DateTime now)
    {
        var age = now - storedAt;
        return age < TimeSpan.Zero || age >= TimeSpan.FromHours(RefreshHours);
    }

    internal readonly record struct StoredSample(DateTime At, Row Row);

    /// <summary>One <c>name, stored-at, seven counters, stats_reset, postmaster_start_time</c> line per cache, tab-separated, an empty field NULL.</summary>
    internal static string SerializeLastStored(IReadOnlyDictionary<string, StoredSample> last)
    {
        var sb = new StringBuilder();
        foreach (var (name, sample) in last.OrderBy(kv => kv.Key, StringComparer.Ordinal))
        {
            var row = sample.Row;
            sb.Append(name).Append('\t').Append(Stamp(sample.At))
              .Append('\t').Append(Number(row.BlksZeroed))
              .Append('\t').Append(Number(row.BlksHit))
              .Append('\t').Append(Number(row.BlksRead))
              .Append('\t').Append(Number(row.BlksWritten))
              .Append('\t').Append(Number(row.BlksExists))
              .Append('\t').Append(Number(row.Flushes))
              .Append('\t').Append(Number(row.Truncates))
              .Append('\t').Append(Stamp(row.StatsReset))
              .Append('\t').Append(Stamp(row.PostmasterStartTime))
              .Append('\n');
        }

        return sb.ToString();

        static string Number(long? value) => value?.ToString(CultureInfo.InvariantCulture) ?? string.Empty;

        static string Stamp(DateTime? value) => value?.ToString("O", CultureInfo.InvariantCulture) ?? string.Empty;
    }

    /// <summary>The caches of the stored lines. A line that does not parse is skipped, so that cache has no last sample.</summary>
    internal static Dictionary<string, StoredSample> ParseLastStored(string? text)
    {
        var last = new Dictionary<string, StoredSample>(StringComparer.Ordinal);
        if (string.IsNullOrEmpty(text))
        {
            return last;
        }

        foreach (var line in text.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            var parts = line.Split('\t');
            if (parts.Length != 11
                || !TryStamp(parts[1], out var at) || at is null
                || !TryNumber(parts[2], out var zeroed) || !TryNumber(parts[3], out var hit) || !TryNumber(parts[4], out var read)
                || !TryNumber(parts[5], out var written) || !TryNumber(parts[6], out var exists) || !TryNumber(parts[7], out var flushes)
                || !TryNumber(parts[8], out var truncates)
                || !TryStamp(parts[9], out var statsReset) || !TryStamp(parts[10], out var postmasterStart))
            {
                continue;
            }

            last[parts[0]] = new StoredSample(at.Value, new Row(parts[0], zeroed, hit, read, written, exists, flushes, truncates, statsReset, postmasterStart));
        }

        return last;

        static bool TryNumber(string field, out long? value)
        {
            value = null;
            if (field.Length == 0)
            {
                return true;
            }

            if (!long.TryParse(field, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed))
            {
                return false;
            }

            value = parsed;
            return true;
        }

        static bool TryStamp(string field, out DateTime? value)
        {
            value = null;
            if (field.Length == 0)
            {
                return true;
            }

            if (!DateTime.TryParse(field, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed))
            {
                return false;
            }

            value = parsed;
            return true;
        }
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* Only a cache that changed, or is due a first or refresh row, reaches here (#12302). No deltas written: every counter is cumulative since stats_reset
           and the read differences them, so a window is recomputable, and a cache without a row in a run is unchanged since its last one. */
        writer
            .Value(row.Name)
            .Value(row.BlksZeroed)
            .Value(row.BlksHit)
            .Value(row.BlksRead)
            .Value(row.BlksWritten)
            .Value(row.BlksExists)
            .Value(row.Flushes)
            .Value(row.Truncates)
            .Value(row.StatsReset)
            .Value(row.PostmasterStartTime);
    }
}
