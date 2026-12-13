/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The service's refill of a rollup the ensure sweep rebuilt WITH NO DATA while its raw table still held rows (#10320).
///
/// <para>The ensure sweep creates a missing rollup WITH NO DATA, and its refresh policy reaches only its own start offset back.
/// When the rollup was dropped (a reshape, a convergence rebuild, an operator drop) on a store whose raw table still holds rows,
/// every older day raw holds would stay empty in it and in every aggregate built on it until an operator ran
/// <c>--backfill-rollups</c>. The raw coverage gate keeps the raw purge held meanwhile, so the rows are there to rebuild from.</para>
///
/// <para><b>The marker.</b> The sweep writes one <c>collect.collector_state</c> row (server 0, <see cref="RebuiltRollupRefillOwner"/>,
/// the view as the key) for each rollup on <see cref="RollupBackfill.Targets"/> it creates while that rollup's raw table holds rows.
/// The row's value is the refill's slice width in the rollup's own buckets. The row is durable, so the refill resumes after a
/// restart at the width it had reached, and it needs no store object of its own. A store whose raw table holds no rows writes none:
/// its rollups will hold everything raw ever gets.</para>
///
/// <para><b>The refill.</b> <see cref="RefillRebuiltRollupsAsync"/> runs inside a housekeeping pass's own budget and works the marked
/// rollups in <see cref="RollupBackfill.Targets"/> order (by depth from raw), so an hourly is refilled before any daily on it: a marked
/// rollup waits while any rollup in its source chain is still marked. It refreshes the legacy Query Store hourly only while the store's
/// freeze of it reads <see cref="LegacyQueryStoreFreeze.NotReached"/> (#10227): on <see cref="LegacyQueryStoreFreeze.Frozen"/> its
/// marker is deleted as stale (<see cref="RollupBackfill.TargetsFor"/>), and on <see cref="LegacyQueryStoreFreeze.Unknown"/> it is left
/// with its marker for a pass that reads the freeze. A marker on a view that is no target at all (one of
/// <see cref="FrozenRollupAggregates"/>, or a retired view) is deleted as stale too. Each rollup is
/// planned the way the operator verb plans it (<see cref="RollupBackfill.Plan"/> on its probe, from its measured floor down to its source's oldest row), passes the verb's disk
/// preflight (<see cref="RollupBackfill.HasRoom"/>) before its first slice of the pass, and is refreshed by the verb's slice runner
/// (<see cref="RollupBackfill.RunSliceAsync"/>) newest first, at most <c>maxSlices</c> slices per pass across every rollup.</para>
///
/// <para><b>The slice width.</b> A slice is a whole number of the rollup's own buckets, from one bucket up to one
/// <see cref="RollupBackfill.SliceWidth"/>, starting at <see cref="RebuiltRollupRefillInitialWidthBuckets"/>. One raw hourly bucket can
/// cost seconds on a large store, so a day-wide slice (or one engine batch of about ten buckets) can outrun the pass's child budget,
/// and a slice cut before any of it commits leaves the floor where it was. So the width halves after a pass cut mid-slice with the
/// floor unmoved (down to one bucket), and doubles after a slice that took under a quarter of the budget (up to one day). A cut at one
/// bucket with the floor unmoved is a WARNING once per UTC day. Only a cut slice that ran a quarter of the budget itself counts, with
/// its 55P03 attempts and the waits after them taken out, so a rollup reached with seconds left or a retry after a policy refresh keeps
/// the width and says nothing. A shutdown is held to the same rule: one that lands after a quarter of the budget of the slice's own run
/// halves the width, and at one bucket warns once per UTC day that the slice did not finish. The slice runner's 55P03 wait stops while
/// a quarter of the budget and one wait are still left, so a slice that gets its lock has a quarter of the budget to run, and a
/// collision with the rollup's own refresh policy defers the rollup to the next pass at the width it learned.</para>
///
/// <para><b>What a slice refreshes.</b> Every slice lies below the rollup's measured floor, so it holds no materialized bucket. A
/// plain refresh materializes only the part of its window the invalidation log still covers, so a slice runs plain only when the log
/// covers all of it, and forced otherwise. A refresh cut after the engine consumed part of a slice's entries therefore cannot leave a
/// hole the next pass skips: the next pass reads the log again and forces that slice.</para>
///
/// <para><b>Beside the operator verb.</b> The verb and the refill plan from the same measured floor, and TimescaleDB serializes
/// refreshes of one aggregate (55P03). Once the verb is done, the refill's next plan is complete and it deletes the marker.</para>
/// </summary>
public static partial class TimescaleSupport
{
    /// <summary>The <c>collect.collector_state</c> owner of the rebuilt-rollup refill markers (#10320), under server 0.</summary>
    internal const string RebuiltRollupRefillOwner = "rebuilt_rollup_refill";

    /// <summary>The most slices one housekeeping pass refreshes across every marked rollup (#10320). A slice is one to 24 hourly
    /// buckets (one bucket for a daily), so this is a runaway bound: the pass's own time budget is what normally ends it.</summary>
    public const int RebuiltRollupRefillSlicesPerPass = 48;

    /// <summary>The slice width, in the rollup's own buckets, a new marker starts at (#10320).</summary>
    public const int RebuiltRollupRefillInitialWidthBuckets = 6;

    /// <summary>How long the reads and the width write after a cut may take: the pass is already over its budget (#10320). Public so the
    /// retention pass counts it in the reserve it keeps for the steps after a capped refill (#10635).</summary>
    public static readonly TimeSpan RebuiltRollupRefillAfterCutTimeout = TimeSpan.FromSeconds(10);

    /// <summary>Writes a rollup's refill marker: $1 the view, $2 the starting slice width.</summary>
    private const string MarkRebuiltRollupSql = $@"
INSERT INTO collect.collector_state AS s (server_id, collector_name, state_key, state_value, updated_at)
VALUES (0, '{RebuiltRollupRefillOwner}', $1, $2, now() AT TIME ZONE 'UTC')
ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at";

    /// <summary>Keeps a standing marker's slice width ($1 the view, $2 the width). Never writes a marker that is gone.</summary>
    private const string UpdateRebuiltRollupWidthSql = $@"
UPDATE collect.collector_state
SET state_value = $2, updated_at = now() AT TIME ZONE 'UTC'
WHERE server_id = 0 AND collector_name = '{RebuiltRollupRefillOwner}' AND state_key = $1";

    /// <summary>Deletes a rollup's refill marker ($1 the view).</summary>
    private const string DeleteRebuiltRollupMarkerSql = $@"
DELETE FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{RebuiltRollupRefillOwner}' AND state_key = $1";

    /// <summary>Every rollup that still has a refill marker, with its slice width.</summary>
    private const string RebuiltRollupMarkersSql = $@"
SELECT state_key, state_value
FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{RebuiltRollupRefillOwner}'";

    /// <summary>The backfill target for <paramref name="view"/>, or null when the view is not on <see cref="RollupBackfill.Targets"/>.</summary>
    internal static RollupBackfillTarget? RebuiltRollupRefillTargetFor(string view)
        => Array.Find(RollupBackfill.Targets, t => string.Equals(t.View, view, StringComparison.Ordinal));

    /// <summary>Writes the refill marker for <paramref name="view"/> at the starting width (#10320).</summary>
    internal static async Task MarkRebuiltRollupAsync(NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        using var mark = new NpgsqlCommand(MarkRebuiltRollupSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        mark.Parameters.AddWithValue(view);
        mark.Parameters.AddWithValue(RebuiltRollupRefillInitialWidthBuckets.ToString(CultureInfo.InvariantCulture));
        await mark.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>The rollups that still have a refill marker (#10320), in no order.</summary>
    public static async Task<IReadOnlySet<string>> ReadRebuiltRollupMarkersAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
        => new HashSet<string>((await ReadRebuiltRollupWidthsAsync(connection, cancellationToken)).Keys, StringComparer.Ordinal);

    /// <summary>Every standing refill marker and the slice width it holds, in the rollup's own buckets (#10320). A value that does
    /// not parse reads as the starting width.</summary>
    public static async Task<IReadOnlyDictionary<string, int>> ReadRebuiltRollupWidthsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var widths = new Dictionary<string, int>(StringComparer.Ordinal);
        using var read = new NpgsqlCommand(RebuiltRollupMarkersSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var text = reader.IsDBNull(1) ? null : reader.GetString(1);
            widths[reader.GetString(0)] = int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var width) && width > 0
                ? width
                : RebuiltRollupRefillInitialWidthBuckets;
        }

        return widths;
    }

    private static async Task WriteRebuiltRollupWidthAsync(NpgsqlConnection connection, string view, int width, CancellationToken cancellationToken)
    {
        using var update = new NpgsqlCommand(UpdateRebuiltRollupWidthSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        update.Parameters.AddWithValue(view);
        update.Parameters.AddWithValue(width.ToString(CultureInfo.InvariantCulture));
        await update.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task DeleteRebuiltRollupMarkerAsync(NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        using var delete = new NpgsqlCommand(DeleteRebuiltRollupMarkerSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        delete.Parameters.AddWithValue(view);
        await delete.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>The note a read whose window reaches below <paramref name="floorUtc"/> carries while the rollup it routes to, or a rollup
    /// in that rollup's source chain, still has a refill marker (#10320). The service refills only where the disk preflight can pass
    /// (the store's free space can be read and is enough), so the note says that and keeps <c>--backfill-rollups</c>, which fills it
    /// at once and is the only way where the refill is off.</summary>
    public static string RebuiltRollupRefillNote(DateTime floorUtc) =>
        "The rollup is being rebuilt from raw below its floor, " +
        floorUtc.ToString("o", CultureInfo.InvariantCulture) +
        ", so points before that instant are missing, not zero, until it is refilled. The service works the refill each hour where it can read the store's free space and the space is enough, and its log says when a pass cannot go on (a plan it refuses, or a slice that does not finish inside the pass's budget). An operator running " +
        OperatorVerbForm.CommandHere("--backfill-rollups") + " fills it now.";

    /// <summary>True when <paramref name="view"/> or any rollup in its source chain is in <paramref name="marked"/> (#10320).</summary>
    public static bool RebuiltRollupRefillPending(string view, IReadOnlySet<string> marked)
    {
        ArgumentNullException.ThrowIfNull(view);
        ArgumentNullException.ThrowIfNull(marked);

        if (marked.Contains(view))
        {
            return true;
        }

        var row = Array.FindIndex(RollupViews, r => string.Equals(r.View, view, StringComparison.Ordinal));
        return row >= 0 && SourceChainMarked(RollupViews[row].Source, marked as HashSet<string> ?? new HashSet<string>(marked, StringComparer.Ordinal));
    }

    /// <summary>The one reader of the refill markers for the reads that route to a rollup (#10320): true when
    /// <paramref name="view"/> or any rollup in its source chain still has a marker. A store without the markers' table, or a
    /// read of it that fails short of a cancellation, answers false, so the disclosure never fails the read it rides on.</summary>
    public static async Task<bool> RebuiltRollupRefillPendingAsync(NpgsqlDataSource postgres, string view, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            return RebuiltRollupRefillPending(view, await ReadRebuiltRollupMarkersAsync(connection, cancellationToken));
        }
        catch (NpgsqlException)
        {
            return false;
        }
    }

    /// <summary>True when a rollup in <paramref name="target"/>'s source chain still has a marker, so its refill waits.</summary>
    private static bool SourceChainMarked(RollupBackfillTarget target, HashSet<string> marked) => SourceChainMarked(target.Source, marked);

    /// <summary>True when <paramref name="source"/> or a rollup below it, walking source links down to raw, still has a marker.</summary>
    private static bool SourceChainMarked(string source, HashSet<string> marked)
    {
        for (var hop = 0; hop < RollupViews.Length; hop++)
        {
            var current = source;
            var parent = Array.FindIndex(RollupViews, r => string.Equals(r.View, current, StringComparison.Ordinal));
            if (parent < 0)
            {
                return false;
            }

            if (marked.Contains(current))
            {
                return true;
            }

            source = RollupViews[parent].Source;
        }

        return false;
    }

    /// <summary>The widest slice the refill takes for a rollup of <paramref name="bucketWidth"/>, in its buckets: one
    /// <see cref="RollupBackfill.SliceWidth"/> (24 for an hourly, 1 for a daily), never under one.</summary>
    public static int RebuiltRollupRefillMaxWidthBuckets(TimeSpan bucketWidth)
        => bucketWidth <= TimeSpan.Zero ? 1 : Math.Max(1, (int)(RollupBackfill.SliceWidth.Ticks / bucketWidth.Ticks));

    /// <summary>The width after a slice that finished in <paramref name="elapsed"/>: doubled (up to <paramref name="maxWidth"/>) when it
    /// took under a quarter of <paramref name="budget"/>, unchanged otherwise.</summary>
    public static int RebuiltRollupRefillWidthAfterSlice(int width, TimeSpan elapsed, TimeSpan budget, int maxWidth)
        => elapsed < budget / 4 ? Math.Min(maxWidth, width * 2) : width;

    /// <summary>The width after a pass was cut mid-slice with the floor unmoved: halved, never under one bucket.</summary>
    public static int RebuiltRollupRefillWidthAfterCut(int width) => Math.Max(1, width / 2);

    /// <summary>True when a slice cut after running <paramref name="ran"/> of its own (the time it spent in 55P03 attempts and the waits
    /// after them taken out) is the width's fault: it ran at least a quarter of <paramref name="budget"/>, the share under which a
    /// finished slice doubles the width. A shorter cut (a rollup reached with seconds left, a retry after a policy refresh, a
    /// shutdown) neither halves the width nor counts as a stall.</summary>
    public static bool RebuiltRollupRefillCutBlamesWidth(TimeSpan ran, TimeSpan budget) => ran >= budget / 4;

    /// <summary>How many passes may defer a rollup on a lock its work could not take (55P03) before the refill warns (#10320), once per
    /// UTC day: at the hourly pass, six hours at the least. Only a pass that runs one of the rollup's slices or deletes its marker starts
    /// the count again. A pass that defers the rollup for another reason (a source still marked, the slice cap, the disk check) neither
    /// counts nor starts it again, so the passes counted need not follow one another.</summary>
    public const int RebuiltRollupRefillLockDeferralsBeforeWarning = 6;

    /// <summary>How far back from the rollup's newest bucket the refill's probe samples its calibration (#10320): a fixed window, so the
    /// rows it reads do not grow with what the refill has filled.</summary>
    public static readonly TimeSpan RebuiltRollupRefillSampleWindow = TimeSpan.FromDays(7);

    /// <summary>The materialization hypertable of the rollup <c>$1</c> names, as a quoted <c>schema.table</c>, then its schema and its
    /// name, or no row when the rollup is not a continuous aggregate on this store.</summary>
    private const string RebuiltRollupRefillMaterializationSql = @"
SELECT format('%I.%I', c.materialization_hypertable_schema, c.materialization_hypertable_name),
       c.materialization_hypertable_schema::text, c.materialization_hypertable_name::text
FROM timescaledb_information.continuous_aggregates AS c
WHERE c.view_schema = 'collect' AND c.view_name = $1";

    /// <summary>A rollup's materialization hypertable (#10320): <see cref="Quoted"/> as a quoted <c>schema.table</c>, and its
    /// <see cref="Schema"/> and <see cref="Name"/> as the catalog holds them.</summary>
    private readonly record struct RebuiltRollupMaterialization(string Quoted, string Schema, string Name);

    /// <summary>Reads <see cref="RebuiltRollupRefillMaterializationSql"/> for <paramref name="view"/>. A rollup that is not a continuous
    /// aggregate throws, a failure of that rollup's pass.</summary>
    private static async Task<RebuiltRollupMaterialization> ResolveRebuiltRollupMaterializationAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string view, CancellationToken cancellationToken)
    {
        using var resolve = new NpgsqlCommand(RebuiltRollupRefillMaterializationSql, connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
        resolve.Parameters.AddWithValue(view);
        await using var reader = await resolve.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
        {
            throw new InvalidOperationException($"collect.{view} is not a continuous aggregate on this store.");
        }

        return new RebuiltRollupMaterialization(reader.GetString(0), reader.GetString(1), reader.GetString(2));
    }

    /// <summary>The oldest bucket <paramref name="view"/>'s materialization hypertable holds, or null when it holds none (#10320): the
    /// floor the refill's probe reads, read the same way. Never through the view, which on a real-time rollup
    /// (<c>materialized_only = false</c>) answers from its source above the watermark too, so an empty rollup would read as holding its
    /// source's oldest row.</summary>
    internal static async Task<DateTime?> RebuiltRollupRefillFloorAsync(NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var materialization = await ResolveRebuiltRollupMaterializationAsync(connection, null, view, cancellationToken);
        using var floor = new NpgsqlCommand($"SELECT min(bucket) FROM {materialization.Quoted}", connection) { CommandTimeout = SetupTimeoutSeconds };
        return await floor.ExecuteScalarAsync(cancellationToken) is DateTime oldest ? oldest : null;
    }

    /// <summary>The refill's probe of one rollup (#10320), planned at the session's own settings: the source's oldest row, the oldest
    /// and newest bucket the rollup has materialized, and its materialized bytes and approximate row count from the chunk statistics.
    /// <paramref name="materialization"/> is the rollup's materialization hypertable, and <c>$1</c> names it as text. The min and max
    /// read that hypertable, never the view: a real-time view (<c>materialized_only = false</c>) answers them from its source above the
    /// watermark too, so an empty rebuilt rollup would read as holding its whole source. Each is one ordered read of the bucket index.
    /// The newest bucket is the end <see cref="RebuiltRollupRefillSampleSql"/> measures its window back from.</summary>
    public static string RebuiltRollupRefillProbeSql(string materialization, string source, string sourceTimeColumn, string sourceFilter = "") => $@"
SELECT
    (SELECT min({sourceTimeColumn}) FROM collect.{source}{sourceFilter}) AS source_oldest,
    (SELECT min(bucket) FROM {materialization}) AS coverage_oldest,
    (SELECT max(bucket) FROM {materialization}) AS coverage_newest,
    approximate_row_count($1::text::regclass) AS materialized_rows,
    hypertable_size($1::text::regclass) AS materialized_bytes";

    /// <summary>The probe's calibration sample (#10320): the distinct buckets and the rows the rollup's materialization hypertable
    /// (<paramref name="materialization"/>) holds over <see cref="RebuiltRollupRefillSampleWindow"/> back from its newest bucket. The
    /// verb's <see cref="RollupBackfill.ProbeSql"/> counts every distinct bucket, a scan that grows with every slice the refill adds. The
    /// sample reads a fixed window, and <see cref="RebuiltRollupRefillCalibrate"/> turns it into bytes per real bucket, so a rollup with
    /// holes is not calibrated over the buckets it does not hold. <c>$1</c> is the window's start, from the newest bucket
    /// <see cref="RebuiltRollupRefillProbeSql"/> read, bound as a value, so the planner excludes every chunk below it when it plans. A
    /// start computed inside the statement excludes none, and a chunk wider than the window is then read whole.</summary>
    public static string RebuiltRollupRefillSampleSql(string materialization) => $@"
SELECT count(DISTINCT bucket) AS sample_buckets, count(*) AS sample_rows
FROM {materialization}
WHERE bucket > $1";

    /// <summary>True when a compressed chunk of the materialization hypertable (<c>$1</c> its schema, <c>$2</c> its name) reaches above
    /// <c>$3</c>, the sample window's start: every chunk not wholly below the start (<c>show_chunks</c> with <c>older_than</c>, in the
    /// dimension's own type) that is compressed. The hypertable is matched by plain equality on the catalog's schema and name, so the
    /// planner narrows the chunk list to that hypertable's chunks. The chunks <c>show_chunks</c> lists are matched by the catalog's own
    /// names, with no cast of a chunk's name, so a chunk retention drops while this runs drops out of the answer instead of failing it.</summary>
    private const string RebuiltRollupRefillWindowCompressedSql = @"
SELECT EXISTS (
    SELECT 1
    FROM timescaledb_information.chunks AS i
    WHERE i.hypertable_schema = $1::name
      AND i.hypertable_name = $2::name
      AND i.is_compressed
      AND NOT EXISTS (
          SELECT 1
          FROM show_chunks(format('%I.%I', $1::text, $2::text)::regclass, older_than => $3::timestamp) AS o(chunk)
          JOIN pg_class AS c ON c.oid = o.chunk
          JOIN pg_namespace AS n ON n.oid = c.relnamespace
          WHERE n.nspname = i.chunk_schema AND c.relname = i.chunk_name))";

    /// <summary>The calibration the refill hands <see cref="RollupBackfill.Plan"/> (#10320): bytes per bucket the rollup really holds.
    /// The sample's distinct buckets are the divisor, never the span between the oldest and newest bucket, which counts the holes too
    /// and so under-estimates, the one direction the preflight must not err. The bytes are the sample's share of the materialized bytes
    /// by rows. With no usable row statistics (a rollup never analyzed, or one the sample covers whole) every byte is charged to the
    /// sample, which over-estimates. When the rollup's whole span, from <paramref name="coverageOldestUtc"/> to
    /// <paramref name="newestBucketUtc"/> at <paramref name="bucketWidth"/>, holds more bytes per bucket than the sample (older days that
    /// held more rows than the newest week), the span's density is taken instead, so a store whose fleet shrank is not under-estimated.</summary>
    public static RollupBackfillProbe RebuiltRollupRefillCalibrate(
        DateTime? sourceOldestUtc, DateTime? coverageOldestUtc, long sampleBuckets, long sampleRows, long materializedRows, long materializedBytes,
        DateTime? newestBucketUtc = null, TimeSpan bucketWidth = default)
    {
        if (sampleBuckets <= 0 || materializedBytes <= 0)
        {
            return new RollupBackfillProbe(sourceOldestUtc, coverageOldestUtc, 0, 0);
        }

        var bytes = sampleRows > 0 && materializedRows > sampleRows
            ? (long)Math.Ceiling((double)materializedBytes * sampleRows / materializedRows)
            : materializedBytes;
        if (coverageOldestUtc is DateTime oldest && newestBucketUtc is DateTime newest && bucketWidth > TimeSpan.Zero && newest >= oldest)
        {
            var spanBuckets = (newest - oldest).Ticks / bucketWidth.Ticks + 1;
            if ((double)materializedBytes * sampleBuckets > (double)bytes * spanBuckets)
            {
                return new RollupBackfillProbe(sourceOldestUtc, coverageOldestUtc, spanBuckets, materializedBytes);
            }
        }

        return new RollupBackfillProbe(sourceOldestUtc, coverageOldestUtc, sampleBuckets, bytes);
    }

    /// <summary>Runs the refill's probe of <paramref name="target"/> (#10320) in one short transaction: the rollup's materialization
    /// hypertable from the catalog (a rollup that is not a continuous aggregate throws, a failure of that rollup's pass),
    /// <see cref="RebuiltRollupRefillProbeSql"/> at the session's own planner settings, then <see cref="RebuiltRollupRefillSampleSql"/>
    /// with the window's start bound. When no chunk the window reaches is compressed, the sample runs alone under
    /// <c>SET LOCAL enable_seqscan = off</c>, which the commit ends: a plain rollup chunk wider than the window that the start cannot
    /// exclude is so read by its bucket index from the start, never whole, at any planner's costing. When a compressed chunk is in the
    /// window, the sample runs at the session's own setting: the setting would push the compressed chunk's own table to an index scan
    /// that reads more than its sequential scan. When compression goes by age, as the compression policy's does, the plain chunks in
    /// such a window lie above the compressed one, wholly inside the window, where a sequential scan reads no row the sample does not
    /// count. A chunk compressed or decompressed by hand can leave a plain chunk across the window's start, which the sample then reads
    /// whole: about one chunk more, with the same answer. Nothing else in the probe is planned under the setting. The check and the
    /// sample are two statements of a READ COMMITTED transaction, so a chunk the policy compresses between them is read under the
    /// setting on that one pass: a few more buffers, with the same answer. An empty rollup binds no start, and the sample counts
    /// nothing. <paramref name="beforeRead"/> is called with each of the two read statements just before it runs, inside the
    /// transaction.</summary>
    public static async Task<RollupBackfillProbe> RebuiltRollupRefillProbeAsync(
        NpgsqlConnection connection, RollupBackfillTarget target, CancellationToken cancellationToken,
        Func<NpgsqlCommand, CancellationToken, Task>? beforeRead = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(target);

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var resolved = await ResolveRebuiltRollupMaterializationAsync(connection, transaction, target.View, cancellationToken);
        var materialization = resolved.Quoted;

        DateTime? sourceOldest, coverageOldest, newest;
        long materializedRows, materializedBytes;
        using (var probe = new NpgsqlCommand(RebuiltRollupRefillProbeSql(materialization, target.Source, target.SourceTimeColumn, RollupBackfill.SourceOldestFilterFor(target.View)), connection, transaction)
        {
            CommandTimeout = SetupTimeoutSeconds,
        })
        {
            probe.Parameters.AddWithValue(materialization);
            if (beforeRead is not null)
            {
                await beforeRead(probe, cancellationToken);
            }

            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            var read = await reader.ReadAsync(cancellationToken);
            DateTime? At(int ordinal) => !read || reader.IsDBNull(ordinal) ? null : reader.GetDateTime(ordinal);
            long Count(int ordinal) => !read || reader.IsDBNull(ordinal) ? 0 : reader.GetInt64(ordinal);
            (sourceOldest, coverageOldest, newest, materializedRows, materializedBytes) = (At(0), At(1), At(2), Count(3), Count(4));
        }

        object start = newest is DateTime n ? DateTime.SpecifyKind(n - RebuiltRollupRefillSampleWindow, DateTimeKind.Unspecified) : DBNull.Value;
        var windowCompressed = false;
        if (newest is not null)
        {
            using var compressed = new NpgsqlCommand(RebuiltRollupRefillWindowCompressedSql, connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
            compressed.Parameters.AddWithValue(resolved.Schema);
            compressed.Parameters.AddWithValue(resolved.Name);
            compressed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = start });
            windowCompressed = await compressed.ExecuteScalarAsync(cancellationToken) is true;
        }

        if (!windowCompressed)
        {
            using var plan = new NpgsqlCommand("SET LOCAL enable_seqscan = off", connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
            await plan.ExecuteNonQueryAsync(cancellationToken);
        }

        long sampleBuckets, sampleRows;
        using (var sample = new NpgsqlCommand(RebuiltRollupRefillSampleSql(materialization), connection, transaction) { CommandTimeout = SetupTimeoutSeconds })
        {
            sample.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = start });
            if (beforeRead is not null)
            {
                await beforeRead(sample, cancellationToken);
            }

            await using var reader = await sample.ExecuteReaderAsync(cancellationToken);
            var read = await reader.ReadAsync(cancellationToken);
            sampleBuckets = !read || reader.IsDBNull(0) ? 0 : reader.GetInt64(0);
            sampleRows = !read || reader.IsDBNull(1) ? 0 : reader.GetInt64(1);
        }

        await transaction.CommitAsync(cancellationToken);
        return RebuiltRollupRefillCalibrate(
            sourceOldest, coverageOldest, sampleBuckets, sampleRows, materializedRows, materializedBytes, newest, target.BucketWidth);
    }

    /// <summary>
    /// The verb's disk preflight on the refill's plan (#10320): null when the store volume has room for
    /// <paramref name="estimatedBytes"/> (<see cref="RollupBackfill.HasRoom"/>), otherwise why not, with the shortfall. A free space that
    /// cannot be read never reaches here: the refill is off on that store, and says so itself.
    /// </summary>
    public static string? RebuiltRollupRefillDiskRefusal(long estimatedBytes, long freeBytes)
    {
        if (RollupBackfill.HasRoom(estimatedBytes, freeBytes))
        {
            return null;
        }

        var required = RollupBackfill.RequiredBytes(estimatedBytes);
        return string.Create(
            CultureInfo.InvariantCulture,
            $"it needs {RollupBackfillPlan.FormatBytes(required)} free (an estimate of {RollupBackfillPlan.FormatBytes(estimatedBytes)} with {RollupBackfill.SafetyFactor:0.##}x headroom, plus the {RollupBackfillPlan.FormatBytes(RollupBackfill.ReserveBytes)} reserve) and the store volume has {RollupBackfillPlan.FormatBytes(freeBytes)}, short by {RollupBackfillPlan.FormatBytes(required - freeBytes)}.");
    }

    /// <summary>
    /// True when the closed entries of <paramref name="invalidations"/> (see <see cref="RollupBackfill.ReadInvalidationLogAsync"/>)
    /// cover the whole half-open window, so a plain refresh of it materializes all of it.
    /// </summary>
    public static bool PendingOverWholeWindow(IReadOnlyList<(long Lowest, long Greatest)> invalidations, DateTime fromUtc, DateTime toUtc)
    {
        ArgumentNullException.ThrowIfNull(invalidations);

        var cursor = RollupBackfill.ToInternalMicroseconds(fromUtc);
        var last = RollupBackfill.ToInternalMicroseconds(toUtc) - 1;
        foreach (var (lowest, greatest) in invalidations.OrderBy(e => e.Lowest))
        {
            if (lowest > cursor)
            {
                return false;
            }

            if (greatest >= last)
            {
                return true;
            }

            cursor = Math.Max(cursor, greatest + 1);
        }

        return false;
    }

    /// <summary>
    /// Works the refill markers the ensure sweep wrote (#10320); see the type's remarks above. Refreshes at most
    /// <paramref name="maxSlices"/> slices in all. <paramref name="freeSpace"/> answers the disk preflight (the free bytes on the store
    /// volume, or why they are unknown). <paramref name="budget"/> is the caller's time budget for the pass: it sets the width rule and
    /// bounds the 55P03 wait, and the caller's <paramref name="cancellationToken"/> enforces it. <paramref name="warnings"/> keeps each
    /// kind of WARNING to once per UTC day per rollup and counts a rollup's lock deferrals since a pass last ran one of its slices. With it null, every other kind
    /// warns every time and the lock deferral warning never fires, since nothing counts the deferrals. <paramref name="beforeSlice"/> and
    /// <paramref name="afterSlice"/> are called around each slice with the view and the slice's bounds. <paramref name="clock"/> answers
    /// the time since the pass began (a stopwatch unless given), which the width rule and the 55P03 wait read. <paramref name="utcNow"/> is
    /// the instant the freeze read judges the store at (the UTC clock unless given). Failure-isolated per rollup: a
    /// throw other than cancellation logs, counts, and the next rollup goes on. Cancellation propagates, and the markers stay for the
    /// next pass.
    /// </summary>
    public static async Task<RebuiltRollupRefillSummary> RefillRebuiltRollupsAsync(
        NpgsqlConnection connection, ILogger? logger, int maxSlices,
        Func<CancellationToken, Task<(long FreeBytes, string? Error)>> freeSpace, TimeSpan budget, CancellationToken cancellationToken,
        RebuiltRollupRefillWarnings? warnings = null,
        Action<string, DateTime, DateTime>? afterSlice = null,
        Action<string, DateTime, DateTime>? beforeSlice = null,
        Func<TimeSpan>? clock = null,
        DateTime? utcNow = null,
        NpgsqlDataSource? dataSource = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(freeSpace);

        var passClock = Stopwatch.StartNew();
        var elapsed = clock ?? (() => passClock.Elapsed);
        var widths = new Dictionary<string, int>(await ReadRebuiltRollupWidthsAsync(connection, cancellationToken), StringComparer.Ordinal);
        var marked = new HashSet<string>(widths.Keys, StringComparer.Ordinal);
        if (marked.Count == 0)
        {
            return new RebuiltRollupRefillSummary(0, 0, 0, 0, 0);
        }

        var disclosure = new RefreshDisclosure(message => logger?.LogWarning("Rebuilt rollup refill: {Message}", message));
        var slicesRun = 0;
        /* What the standing markers that passed their preflight this pass still have to write: a later rollup's preflight counts it too. */
        var pendingBytes = 0L;
        var completed = 0;
        var deferred = 0;
        var failures = 0;

        /* Each kind of WARNING once per UTC day per rollup, the repeats at Debug. */
        LogLevel Daily(string view, string kind) => warnings is null || warnings.ShouldWarn(view, kind) ? LogLevel.Warning : LogLevel.Debug;

        /* #10335, #10338: the store's legacy Query Store hourly freeze (#10227) decides that hourly alone. The refill is an automatic
           pass, so it refreshes the legacy hourly only on NotReached, as the hole walk does (HoleWalkTargetsFor). Every other view is
           worked on every verdict. */
        var freeze = await ReadLegacyQueryStoreHourlyFreezeAsync(connection, utcNow ?? DateTime.UtcNow, cancellationToken);
        var targets = RollupBackfill.TargetsFor(freeze);

        /* #10347: Unknown is not only a failed read. A store whose latch is written and whose policy is detached, with the daily copy's
           marker not done and the milestone slipped, reads Unknown on every pass until the copy finishes or the milestone holds again, and both legacy markers stand
           across all of them (--backfill-rollups refreshes both legacy views on Unknown, but never reads or deletes a marker). Information ("left N") would say nothing, so the deferral warns, once a UTC day per view. */
        void WarnDeferredOnUnknownFreeze(string view) => logger?.Log(
            Daily(view, "freeze-unknown"),
            "Rebuilt rollup refill: {View} is not refilled and its marker stays, because the store's legacy Query Store freeze reads Unknown (a read that failed, or a store whose freeze latch is written with the policy detached, no whole daily copy and the corrected hourly short of the hourly tier's horizon). The store leaves Unknown when the daily copy finishes or the corrected hourly reaches the horizon again, and the first pass that reads the freeze as Frozen or NotReached then works the marker or deletes it. --backfill-rollups refills the view's rows now (and, on a store whose raw is deep enough, can deepen the corrected hourly to the horizon), but the marker and this warning stay until such a pass.",
            view);

        /* A marker whose view is not one of the freeze's targets (a legacy hourly this store froze, or a retired view) has nothing to
           refill and is deleted. On Unknown (a read that failed) the legacy hourly stays a target and keeps its marker: a pass that
           reads the freeze works it or deletes it. */
        foreach (var stale in marked.Where(v => !targets.Any(t => string.Equals(t.View, v, StringComparison.Ordinal))).ToArray())
        {
            await DeleteRebuiltRollupMarkerAsync(connection, stale, cancellationToken);
            warnings?.LockDeferralsEnded(stale);
            marked.Remove(stale);
        }

        foreach (var target in targets)
        {
            if (!marked.Contains(target.View))
            {
                continue;
            }

            /* Unknown: a guess would refresh a rollup that may be frozen, so the legacy hourly waits for a pass that reads the freeze. Its
               marker stays, so a rollup built on it waits too. */
            if (freeze == LegacyQueryStoreFreeze.Unknown && IsLegacyQueryStoreHourly(target.View))
            {
                deferred++;
                WarnDeferredOnUnknownFreeze(target.View);
                continue;
            }

            if (SourceChainMarked(target, marked) || slicesRun >= maxSlices)
            {
                deferred++;
                /* #10347: the legacy daily is built on the legacy hourly, so its marker waits on the hourly's Unknown too. */
                if (freeze == LegacyQueryStoreFreeze.Unknown && marked.Contains(QueryStoreStatsHourlyView)
                    && string.Equals(target.View, QueryStoreStatsDailyView, StringComparison.Ordinal))
                {
                    WarnDeferredOnUnknownFreeze(target.View);
                }

                continue;
            }

            var startWidth = 0;
            var width = 0;
            var estimate = 0L;
            var cleared = false;
            try
            {
                var probe = await RebuiltRollupRefillProbeAsync(connection, target, cancellationToken);
                var stoppedShort = false;
                var rawBytes = await RollupBackfill.RawBytesAsync(connection, target.RawTable, cancellationToken);
                var plan = RollupBackfill.Plan(
                    target.View, probe.SourceOldestUtc, probe.CoverageOldestUtc, probe.MaterializedBuckets, probe.MaterializedBytes, rawBytes, target.BucketWidth);
                if (plan.Refusal is not null)
                {
                    failures++;
                    logger?.Log(
                        Daily(target.View, "refused"),
                        "Rebuilt rollup refill: {View} is not refilled, its plan is refused: {Refusal} The marker stays until --backfill-rollups or a later pass can refill it.",
                        target.View, plan.Refusal);
                    continue;
                }

                if (!plan.IsComplete)
                {
                    estimate = plan.EstimatedBytes;
                    var (freeBytes, freeError) = await freeSpace(cancellationToken);
                    if (freeError is not null)
                    {
                        /* The verb's own free-space read is the only source the store has, so with it unanswered no pass can clear the
                           preflight: the refill is off here until the operator runs the verb with the figure. */
                        deferred++;
                        logger?.Log(
                            Daily(target.View, "disk-unknown"),
                            "Rebuilt rollup refill: {View} is not refilled on this store: the free space on the store volume cannot be read ({Error}), so the disk preflight cannot pass and the automatic refill is off here. The marker stays. Run --backfill-rollups with --free-space to refill it.",
                            target.View, freeError);
                        continue;
                    }

                    if (RebuiltRollupRefillDiskRefusal(plan.EstimatedBytes + pendingBytes, freeBytes) is string noRoom)
                    {
                        deferred++;
                        var earlier = pendingBytes > 0
                            ? " The estimate includes " + RollupBackfillPlan.FormatBytes(pendingBytes) + " that rollups which passed this check earlier in the pass still have to write."
                            : "";
                        logger?.Log(
                            Daily(target.View, "disk"),
                            "Rebuilt rollup refill: {View} is not refilled this pass, {Refusal}{Earlier} The marker stays. Make room, or run --backfill-rollups (with --free-space when the store is on another host).",
                            target.View, noRoom, earlier);
                        continue;
                    }

                    /* #10634: V337 creates the CPU hourly aggregates and marks them for this refill without a sweep before it, and the sweep's
                       own width step may have failed for the view. The first slice would then make chunks at TimescaleDB's default width.
                       Nothing happens when the width is set or the view is not off the grid. #10654, #10663: it runs before `cleared` is set,
                       so a width that cannot be set runs no slice, keeps the marker and the stored width, and its remainder does not count
                       against a later rollup's preflight. A lock timeout on the dimension row (55P03) goes to the lock catch below and defers
                       this rollup under its lock-deferral count, and any other failure goes to the failure catch, as a slice's would. */
                    await EnsureOffGridMaterializationChunkIntervalAsync(connection, target.View, cancellationToken);

                    /* Only a rollup that passed its own preflight may write, so only its remainder counts against a later one. */
                    cleared = true;
                    var maxWidth = RebuiltRollupRefillMaxWidthBuckets(target.BucketWidth);
                    startWidth = widths[target.View];
                    width = Math.Clamp(startWidth, 1, maxWidth);
                    var floorAtStart = probe.CoverageOldestUtc;
                    var invalidations = await RollupBackfill.ReadInvalidationLogAsync(connection, target.View, cancellationToken);
                    var ranAll = true;
                    for (var end = plan.ToUtc; end > plan.FromUtc;)
                    {
                        if (slicesRun >= maxSlices)
                        {
                            ranAll = false;
                            break;
                        }

                        /* A budget already spent between slices is not a slice the width can be blamed for. */
                        cancellationToken.ThrowIfCancellationRequested();

                        /* The next slice starts at the bucket of the source's newest row below it: a stretch the source holds no row in has
                           nothing to materialize, and walking it slice by slice would spend every pass's slice cap on it. */
                        if (await NewestSourceBelowAsync(connection, target, end, cancellationToken) is not DateTime below)
                        {
                            break;
                        }

                        /* A newest row below the plan's start reached the source after the plan was made: the plan's range holds no row
                           below this slice, and a slice stepped down to that row would open on the plan's start after its own end
                           (TimescaleDB's 22023). The rows below the start are still the refill's, so the marker stays and the next pass
                           plans again from the source's new oldest row. */
                        if (below < plan.FromUtc)
                        {
                            logger?.LogInformation(
                                "Rebuilt rollup refill: {View} stops at its plan's start this pass, its source holds a row at {Below} below it that reached the source after the plan was made. The marker stays, and the next pass plans again from that row.",
                                target.View, below);
                            ranAll = false;
                            break;
                        }

                        var top = AlignDown(below, target.BucketWidth) + target.BucketWidth;
                        if (top < end)
                        {
                            if (end - top >= RollupBackfill.SliceWidth * RebuiltRollupRefillSlicesPerPass)
                            {
                                logger?.Log(
                                    Daily(target.View, "gap"),
                                    "Rebuilt rollup refill: {View}'s source holds no row from {Top} to {End}; the refill steps over that stretch.",
                                    target.View, top, end);
                            }

                            end = top;
                        }

                        var start = end - TimeSpan.FromTicks(target.BucketWidth.Ticks * width);
                        if (start < plan.FromUtc)
                        {
                            start = plan.FromUtc;
                        }

                        var force = !PendingOverWholeWindow(invalidations, start, end);
                        beforeSlice?.Invoke(target.View, start, end);
                        var waited = TimeSpan.Zero;
                        var sliceStart = elapsed();
                        RefreshResult sliceResult;
                        try
                        {
                            /* The 55P03 wait stops while a quarter of the budget and one wait are still left: a slice that gets its lock
                               has a quarter of the budget to run, and one that cannot defers the rollup at the width this pass learned. */
                            sliceResult = await RollupBackfill.RunSliceResultAsync(
                                connection, target.View, start, end, disclosure, cancellationToken, force: force,
                                budgetLeft: () => budget - elapsed() - (budget / 4), concurrentWait: w => waited += w, dataSource: dataSource);
                        }
                        catch (OperationCanceledException)
                        {
                            /* Only the slice's own run is held against the width: the 55P03 attempts and the waits after them are not. */
                            var blamed = RebuiltRollupRefillCutBlamesWidth(elapsed() - sliceStart - waited, budget);
                            await AfterCutMidSliceAsync(connection, logger, target.View, floorAtStart, width, blamed, Daily);
                            throw;
                        }

                        if (sliceResult.Skipped)
                        {
                            /* #10720: the rollup's refresh floor (or the day-grain daily's skipped partial day) left this slice's range out and
                               nothing ran. It is not a slice run: it does not count against the pass's slice cap, end the rollup's run of lock
                               deferrals, or teach the width, because a refresh that did nothing says nothing about what a slice costs. The
                               stretch below it is still walked, and the floor check after the loop says where the rollup stops. */
                            end = start;
                            continue;
                        }

                        slicesRun++;
                        /* A slice ran: the rollup's run of lock deferrals ends. Only a slice and a deleted marker end it. */
                        warnings?.LockDeferralsEnded(target.View);
                        afterSlice?.Invoke(target.View, start, end);
                        width = RebuiltRollupRefillWidthAfterSlice(width, elapsed() - sliceStart, budget, maxWidth);
                        end = start;
                    }

                    if (width != startWidth)
                    {
                        await WriteRebuiltRollupWidthAsync(connection, target.View, width, cancellationToken);
                    }

                    if (!ranAll)
                    {
                        deferred++;
                        continue;
                    }

                    var floor = await RebuiltRollupRefillFloorAsync(connection, target.View, cancellationToken);
                    var sourceOldest = await RollupBackfill.OldestInstantAsync(connection, target.Source, target.SourceTimeColumn, cancellationToken, RollupBackfill.SourceOldestFilterFor(target.View));
                    /* #11622: the oldest row only counts as a gap when its bucket is one the plan could have written, a bucket that has
                       closed and lies below the plan's end (the slices' own end, cut to a whole bucket below now or below the floor the
                       rollup already held). A store only minutes old holds every raw row in the open bucket: no slice has a row to
                       write, the floor stays null, and --backfill-rollups cannot fill what the refill is not meant to write either. */
                    if (sourceOldest is DateTime oldest
                        && AlignDown(oldest, target.BucketWidth) < plan.ToUtc
                        && (floor is not DateTime reached || reached > oldest))
                    {
                        /* Every slice of the plan ran and the floor still stops short: the slice runner has done what it does, and the
                           forced whole-range repair is the operator verb's. Said once and the marker cleared, so no pass repeats it.
                           #11622: a rollup with no rows at all says so, never a null where the floor belongs. */
                        var stops = floor is DateTime held
                            ? "stops at " + held.ToString(CultureInfo.InvariantCulture)
                            : "has no rows yet";
                        logger?.LogWarning(
                            "Rebuilt rollup refill: {View} {Stops} after every slice down to its source's oldest row ({Oldest}); --backfill-rollups repairs the rest.",
                            target.View, stops, oldest);
                        stoppedShort = true;
                    }
                }

                await DeleteRebuiltRollupMarkerAsync(connection, target.View, cancellationToken);
                /* The marker is gone, and its run of lock deferrals with it: a later rebuild of the view counts from zero. */
                warnings?.LockDeferralsEnded(target.View);
                marked.Remove(target.View);
                completed++;
                if (probe.SourceOldestUtc is null)
                {
                    /* A source with no rows (a frozen legacy Query Store hourly under the legacy daily, or an empty raw table) leaves
                       nothing to refill, and the view holds no history to speak of. */
                    logger?.LogInformation(
                        "Rebuilt rollup refill: {View}'s source {Source} holds no rows, so there is nothing to refill and the marker is deleted.",
                        target.View, target.Source);
                }
                else if (!stoppedShort)
                {
                    /* #10809: said only when the measured floor reached the source's oldest row, or when that row lies in a bucket the
                       plan does not write (#11622), one at or above the plan's end that the refresh policy owns. A pass that ends short
                       has already warned above with the floor and the row it did not reach. */
                    logger?.LogInformation("Rebuilt rollup refill: {View} holds its source's history again.", target.View);
                }
            }
            catch (Exception ex) when (ex is PostgresException { SqlState: RollupBackfill.ConcurrentRefreshSqlState } or QueryStoreDailyCopyLockHeldException)
            {
                /* A lock the rollup's work needs (its probe's reads, its width step's dimension row, a slice's refresh that its own policy may be running, or the
                   corrected daily copy's lock a corrected daily slice takes) was not taken before the wait for it ended (the session's
                   lock_timeout, the slice runner's retries running out of the pass's budget, or the copy holding its lock): not now,
                   next pass, at the width this pass learned. */
                deferred++;
                if (width > 0 && width != startWidth)
                {
                    await KeepWidthAfterCutAsync(connection, logger, target.View, width);
                }

                var inARow = warnings?.DeferredOnALock(target.View) ?? 0;
                if (inARow >= RebuiltRollupRefillLockDeferralsBeforeWarning)
                {
                    logger?.Log(
                        Daily(target.View, "lock"),
                        "Rebuilt rollup refill: {View} has been deferred on a lock by {Passes} passes since a pass last ran one of its slices, each time because the refill could not take a lock it needs before its wait for that lock ended. The marker stays, and --backfill-rollups refills it without the pass's budget.",
                        target.View, inARow);
                }
                else
                {
                    logger?.LogInformation(
                        "Rebuilt rollup refill: {View} could not take a lock it needs this pass; it resumes next pass from the measured floor.", target.View);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failures++;
                logger?.LogWarning(
                    "Rebuilt rollup refill of {View} failed; the marker stays and a later pass resumes it from the measured floor: {Message}",
                    target.View, ex.Message);
            }
            finally
            {
                if (cleared && marked.Contains(target.View))
                {
                    pendingBytes += estimate;
                }
            }
        }

        return new RebuiltRollupRefillSummary(slicesRun, completed, deferred, failures, marked.Count);
    }

    /// <summary>A pass cut mid-slice. A cut the width is not blamed for (<see cref="RebuiltRollupRefillCutBlamesWidth"/>), or one
    /// after the floor moved since the rollup's work in this pass began, keeps the width this pass learned. Otherwise the next pass
    /// takes half the width, and a cut at one bucket says so once per UTC day. Runs on the cut pass's connection under its own short
    /// timeout, not the cut token, and never hides the cut: a failure here is logged and the caller rethrows the cancellation.</summary>
    private static async Task AfterCutMidSliceAsync(
        NpgsqlConnection connection, ILogger? logger, string view, DateTime? floorAtStart, int width, bool blamed,
        Func<string, string, LogLevel> daily)
    {
        try
        {
            using var shortWait = new CancellationTokenSource(RebuiltRollupRefillAfterCutTimeout);
            if (!blamed)
            {
                await WriteRebuiltRollupWidthAsync(connection, view, width, shortWait.Token);
                return;
            }

            /* The probe's floor, read the same way: a floor through a real-time view would read its source's oldest row and never match. */
            var floor = await RebuiltRollupRefillFloorAsync(connection, view, shortWait.Token);
            if (floor != floorAtStart)
            {
                await WriteRebuiltRollupWidthAsync(connection, view, width, shortWait.Token);
                return;
            }

            if (width > 1)
            {
                await WriteRebuiltRollupWidthAsync(connection, view, RebuiltRollupRefillWidthAfterCut(width), shortWait.Token);
                return;
            }

            logger?.Log(
                daily(view, "stalled"),
                "Rebuilt rollup refill: {View} made no progress this pass, its one-bucket slice below {Floor} did not finish inside the budget. The marker stays, and --backfill-rollups refills it without the pass's budget.",
                view, floor);
        }
        catch (Exception ex)
        {
            /* The short timeout's own cancellation lands here too: the caller rethrows the pass's cut either way. */
            logger?.LogDebug("Rebuilt rollup refill: the width of {View} was not kept after a cut: {Message}", view, ex.Message);
        }
    }

    /// <summary>The newest instant <paramref name="target"/>'s source holds below <paramref name="end"/>, or null when it holds none: one
    /// index lookup.</summary>
    private static async Task<DateTime?> NewestSourceBelowAsync(
        NpgsqlConnection connection, RollupBackfillTarget target, DateTime end, CancellationToken cancellationToken)
    {
        using var read = new NpgsqlCommand(
            $"SELECT max({target.SourceTimeColumn}) FROM collect.{target.Source} WHERE {target.SourceTimeColumn} < $1", connection)
        {
            CommandTimeout = SetupTimeoutSeconds,
        };
        read.Parameters.AddWithValue(end);
        return await read.ExecuteScalarAsync(cancellationToken) is DateTime newest ? newest : null;
    }

    /// <summary>Keeps the width a pass learned for a rollup it defers on a 55P03, under the short after-cut timeout. A failure is
    /// logged at Debug: the width is a heuristic, and the next pass starts from the stored one.</summary>
    private static async Task KeepWidthAfterCutAsync(NpgsqlConnection connection, ILogger? logger, string view, int width)
    {
        try
        {
            using var shortWait = new CancellationTokenSource(RebuiltRollupRefillAfterCutTimeout);
            await WriteRebuiltRollupWidthAsync(connection, view, width, shortWait.Token);
        }
        catch (Exception ex)
        {
            logger?.LogDebug("Rebuilt rollup refill: the width of {View} was not kept after a deferral: {Message}", view, ex.Message);
        }
    }
}

/// <summary>Keeps each kind of rebuilt-rollup refill WARNING (#10320) to once per UTC day per rollup. One instance per service
/// process: a restart may say it once more.</summary>
public sealed class RebuiltRollupRefillWarnings
{
    private readonly Dictionary<(string View, string Kind), DateTime> _warnedOn = new();
    private readonly Func<DateTime> _utcNow;

    public RebuiltRollupRefillWarnings(Func<DateTime>? utcNow = null) => _utcNow = utcNow ?? (() => DateTime.UtcNow);

    /// <summary>True the first time <paramref name="kind"/> is asked for <paramref name="view"/> on a UTC day.</summary>
    public bool ShouldWarn(string view, string kind)
    {
        var today = _utcNow().Date;
        lock (_warnedOn)
        {
            if (_warnedOn.TryGetValue((view, kind), out var day) && day == today)
            {
                return false;
            }

            _warnedOn[(view, kind)] = today;
            return true;
        }
    }

    private readonly Dictionary<string, int> _lockDeferrals = new(StringComparer.Ordinal);

    /// <summary>Counts a pass that deferred <paramref name="view"/> on a lock its work could not take (55P03), and returns how many
    /// passes have deferred it on a lock since one last ran a slice of it (or its marker was deleted).</summary>
    public int DeferredOnALock(string view)
    {
        lock (_lockDeferrals)
        {
            var inARow = (_lockDeferrals.TryGetValue(view, out var n) ? n : 0) + 1;
            _lockDeferrals[view] = inARow;
            return inARow;
        }
    }

    /// <summary>A pass ran a slice of <paramref name="view"/> or deleted its marker: its run of lock deferrals starts again, so a later
    /// rebuild of the view counts from zero. A cancel, a disk refusal, unknown free space, a refused plan or a failure leaves the run
    /// as it is.</summary>
    public void LockDeferralsEnded(string view)
    {
        lock (_lockDeferrals)
        {
            _lockDeferrals.Remove(view);
        }
    }
}

/// <summary>One pass of the rebuilt-rollup refill (#10320): slices refreshed, rollups finished (marker deleted), rollups left for a
/// later pass (a source still marked, the pass's slice cap reached, no room on the store volume, a policy refresh in the way, or the
/// legacy Query Store hourly on a freeze read that failed),
/// isolated failures, and markers still standing.</summary>
public readonly record struct RebuiltRollupRefillSummary(int SlicesRun, int Completed, int Deferred, int Failures, int MarkersLeft);
