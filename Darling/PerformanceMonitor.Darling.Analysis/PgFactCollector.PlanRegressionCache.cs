/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using Npgsql;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgFactCollector
{
    /// <summary>
    /// The PLAN_REGRESSION candidate rows of a current pass, kept per store and server for reuse while fresh (#5812). A
    /// reuse skips only the read: the input check (#5630, #5631), the worst-N cut and the fact still run.
    /// <para><b>Reuse</b> is only for a current MCP or viewer call
    /// (<see cref="AnalysisContext.ReusePlanRegressionCandidates"/>, no <c>as_of</c>) within <see cref="RefreshAfter"/> and
    /// with the same <see cref="ShapeOf"/>. The read has no upper time bound, so a past <c>as_of</c> never reads or fills
    /// it. The scheduled pass never reuses (<see cref="AnalysisContext.RefreshPlanRegressionCandidates"/>): it always
    /// reads and refills.</para>
    /// <para><b>Holds</b> one entry per store and server. A failed read stores nothing, so the older entry serves until it
    /// expires. <see cref="Store"/> evicts expired entries and unmonitored servers (<see cref="RetainServers"/>).</para>
    /// <para><b>Operator effect:</b> a reused answer can miss a new regression or show a finished one for up to one
    /// cadence, plus the deferral of a late scheduled pass (#8539). <c>analyze_server</c> with no <c>as_of</c> also saves
    /// findings (<see cref="AnalysisContext.PersistFindings"/>), so those can be as old as <see cref="RefreshAfter"/>.</para>
    /// </summary>
    internal sealed class PlanRegressionCandidateCache
    {
        /// <summary>The one cache the service's analysis services share: the scheduled pass fills it and the MCP tools
        /// read it, in the same process.</summary>
        internal static readonly PlanRegressionCandidateCache Shared = new();

        /// <summary>The reuse window before the service sets it: the default analysis cadence, 30 minutes (ruling R3 on #5812).</summary>
        internal static readonly TimeSpan DefaultRefreshAfter = TimeSpan.FromMinutes(30);

        private long _refreshAfterTicks = DefaultRefreshAfter.Ticks;

        /// <summary>How long a read's candidates serve the MCP and viewer calls after it: one analysis cadence plus the longest
        /// the scheduled pass is ordinarily deferred (#8539). The service sets it from the configured interval on every scheduling
        /// tick (<c>DarlingWorker</c>).</summary>
        internal TimeSpan RefreshAfter
        {
            get => TimeSpan.FromTicks(System.Threading.Interlocked.Read(ref _refreshAfterTicks));
            set => System.Threading.Interlocked.Exchange(ref _refreshAfterTicks, value.Ticks);
        }

        /// <summary>How far behind the clock a pass's window end may sit and still count as current.</summary>
        internal static readonly TimeSpan CurrentSlack = TimeSpan.FromMinutes(5);

        /// <summary>The separator before a daily read's watermarks in its shape, so a moved watermark is told apart from
        /// any other change of shape.</summary>
        private const char WatermarkSeparator = '\u001d';

        private readonly ConcurrentDictionary<(string Store, int ServerId), Entry> _entries = new();

        /// <summary>The monitored servers, as the service last published them; null until it does (a test's own cache),
        /// and then no entry is evicted for its server.</summary>
        private volatile IReadOnlySet<int>? _servers;

        private int _hits;
        private int _misses;

        /// <summary>Passes that reused an entry (a test seam).</summary>
        internal int Hits => System.Threading.Volatile.Read(ref _hits);

        /// <summary>Current passes that read live, because no fresh entry of their shape existed (a test seam).</summary>
        internal int Misses => System.Threading.Volatile.Read(ref _misses);

        /// <summary>The entries held now (a test seam).</summary>
        internal int Count => _entries.Count;

        internal sealed record Entry(string Shape, DateTime ReadAtUtc, IReadOnlyList<PlanRegressionCandidate> Candidates);

        /// <summary>Why a current pass reused an entry or read live.</summary>
        internal enum ReuseDecision
        {
            /// <summary>Reused: the same shape, read less than <see cref="RefreshAfter"/> ago.</summary>
            Hit,

            /// <summary>Read live: no entry for this store and server.</summary>
            NoEntry,

            /// <summary>Read live: the pass's window does not end within <see cref="CurrentSlack"/> of now.</summary>
            NotCurrent,

            /// <summary>Read live: the entry is <see cref="RefreshAfter"/> old or more (or from the future, after a clock step).</summary>
            Stale,

            /// <summary>Read live: the same read except a built day's watermark, which the hourly builder moved.</summary>
            WatermarkMoved,

            /// <summary>Read live: a different read (SQL, window, built days or scope).</summary>
            ShapeDiffers,
        }

        /// <summary>The reuse rule, pure so it can be pinned: the same shape, a current pass, and an entry read less than
        /// <paramref name="refreshAfter"/> ago (and not in the future, which a clock step back would make it).</summary>
        internal static bool CanReuse(Entry? entry, string shape, DateTime timeRangeEndUtc, DateTime nowUtc, TimeSpan refreshAfter) =>
            Decide(entry, shape, timeRangeEndUtc, nowUtc, refreshAfter) == ReuseDecision.Hit;

        /// <summary>The reuse rule with its reason.</summary>
        internal static ReuseDecision Decide(Entry? entry, string shape, DateTime timeRangeEndUtc, DateTime nowUtc, TimeSpan refreshAfter)
        {
            if (entry is null)
            {
                return ReuseDecision.NoEntry;
            }

            if (!IsCurrent(timeRangeEndUtc, nowUtc))
            {
                return ReuseDecision.NotCurrent;
            }

            if (entry.ReadAtUtc > nowUtc || nowUtc - entry.ReadAtUtc >= refreshAfter)
            {
                return ReuseDecision.Stale;
            }

            if (string.Equals(entry.Shape, shape, StringComparison.Ordinal))
            {
                return ReuseDecision.Hit;
            }

            var cached = entry.Shape.LastIndexOf(WatermarkSeparator);
            var current = shape.LastIndexOf(WatermarkSeparator);
            return cached >= 0 && cached == current && string.CompareOrdinal(entry.Shape, 0, shape, 0, cached) == 0
                ? ReuseDecision.WatermarkMoved
                : ReuseDecision.ShapeDiffers;
        }

        /// <summary>A pass is current when its window ends within <see cref="CurrentSlack"/> of now.</summary>
        internal static bool IsCurrent(DateTime timeRangeEndUtc, DateTime nowUtc) => timeRangeEndUtc >= nowUtc - CurrentSlack;

        internal IReadOnlyList<PlanRegressionCandidate>? TryGet(string store, int serverId, string shape, DateTime timeRangeEndUtc, DateTime nowUtc) =>
            TryGet(store, serverId, shape, timeRangeEndUtc, nowUtc, out _);

        internal IReadOnlyList<PlanRegressionCandidate>? TryGet(
            string store, int serverId, string shape, DateTime timeRangeEndUtc, DateTime nowUtc, out ReuseDecision decision)
        {
            _entries.TryGetValue((store, serverId), out var entry);
            decision = Decide(entry, shape, timeRangeEndUtc, nowUtc, RefreshAfter);
            if (decision == ReuseDecision.Hit)
            {
                System.Threading.Interlocked.Increment(ref _hits);
                return entry!.Candidates;
            }

            System.Threading.Interlocked.Increment(ref _misses);
            return null;
        }

        /// <summary>
        /// Keeps a read's candidates for its server, and evicts every entry that can no longer serve: one read
        /// <see cref="RefreshAfter"/> or more before this one, or for a server outside the last published set
        /// (<see cref="RetainServers"/>). An entry is removed only if it is still the one judged, so a concurrent
        /// <see cref="Store"/> for that server is never lost.
        /// </summary>
        internal void Store(string store, int serverId, string shape, DateTime readAtUtc, IReadOnlyList<PlanRegressionCandidate> candidates)
        {
            _entries[(store, serverId)] = new Entry(shape, readAtUtc, candidates.ToArray());

            var refreshAfter = RefreshAfter;
            var servers = _servers;
            foreach (var pair in _entries)
            {
                if (pair.Key == (store, serverId))
                {
                    continue;
                }

                if (readAtUtc - pair.Value.ReadAtUtc >= refreshAfter || (servers is not null && !servers.Contains(pair.Key.ServerId)))
                {
                    _entries.TryRemove(pair);
                }
            }
        }

        /// <summary>The servers being monitored, which the service publishes on every load of its server set; the next
        /// <see cref="Store"/> evicts the entries of every other server.</summary>
        internal void RetainServers(IEnumerable<int> serverIds) => _servers = new HashSet<int>(serverIds);

        /// <summary>
        /// Everything the read's result depends on apart from the clock: the SQL after the scope marker, the window start, the
        /// built days, the exact window start of an exact-bound read (<paramref name="exactWindowStart"/>) and the parameters
        /// past the <paramref name="timeParameters"/> leading ones. Watermarks (<paramref name="watermarkParameter"/>) go last
        /// so <see cref="Decide"/> can report a moved one.
        /// </summary>
        internal static string ShapeOf(
            NpgsqlCommand cmd, int timeParameters, DateTime windowFloor, IReadOnlyList<DateOnly> builtDays,
            DateTime? exactWindowStart = null, int? watermarkParameter = null)
        {
            var shape = new StringBuilder(cmd.CommandText.Length + 128);
            shape.Append(cmd.CommandText).Append('\u001f');
            shape.Append(windowFloor.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)).Append('\u001f');
            shape.AppendJoin(',', builtDays.Select(d => d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture))).Append('\u001f');
            if (exactWindowStart is { } exact)
            {
                shape.Append(exact.ToString("O", CultureInfo.InvariantCulture)).Append('\u001f');
            }

            for (var i = timeParameters; i < cmd.Parameters.Count; i++)
            {
                if (i != watermarkParameter)
                {
                    shape.Append(FormatValue(cmd.Parameters[i].Value)).Append('\u001f');
                }
            }

            if (watermarkParameter is { } watermarks && watermarks < cmd.Parameters.Count)
            {
                shape.Append(WatermarkSeparator).Append(FormatValue(cmd.Parameters[watermarks].Value));
            }

            return shape.ToString();
        }

        private static string FormatValue(object? value) => value switch
        {
            null or DBNull => "<null>",
            string text => text,
            System.Collections.IEnumerable items => string.Join('\u001e', items.Cast<object?>().Select(FormatValue)),
            IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
            _ => value.ToString() ?? string.Empty,
        };
    }

    /// <summary>The cache this collector's PLAN_REGRESSION fact uses: the shared one, or a test's own.</summary>
    internal PlanRegressionCandidateCache PlanRegressionCache { get; set; } = PlanRegressionCandidateCache.Shared;

    /// <summary>The store this collector reads, as the cache keys it: host, port and database, not the role, so the
    /// service's and the MCP server's data sources share one entry per server.</summary>
    private string StoreIdentity
    {
        get
        {
            if (_storeIdentity is null)
            {
                var builder = new NpgsqlConnectionStringBuilder(_postgres.ConnectionString);
                _storeIdentity = string.Join('|', builder.Host, builder.Port.ToString(CultureInfo.InvariantCulture), builder.Database);
            }

            return _storeIdentity;
        }
    }

    private string? _storeIdentity;
}
