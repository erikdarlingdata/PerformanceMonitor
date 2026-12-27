/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads measured b-tree index bloat (<c>pg_index_bloat</c>, #2561): the latest MEASUREMENT per index in the window,
/// not the latest row, because the collector rotates which indexes it measures and labels the rest (#3153).
///
/// <para>Ranked by reclaimable bytes, not density. The estimate scales <c>index_bytes</c> by the density shortfall
/// against 90, a floor near a healthy index, so confirm with a post-rebuild density before acting.</para>
///
/// <para>Skipped indexes sort first. An empty index keeps its row (#3121): <c>pgstatindex</c> returns NaN, read as
/// NULL with 0 reclaimable.</para>
///
/// <para>A <c>LIMIT</c> can return only skipped rows, so <see cref="GetCoverageVerdictAsync"/> supplies the
/// denominator (#3278). Shared by the WPF tab and MCP (#2530).</para>
/// </summary>
public static class DarlingPgIndexBloatReader
{
    /// <param name="AvgLeafDensity">The server's figure. NULL when skipped or empty (<c>pgstatindex</c> returns NaN).</param>
    /// <param name="LeafFragmentation">As above.</param>
    /// <param name="EstimatedReclaimableBytes">From the density shortfall against 90%. NULL when not measured, 0 at or
    /// above the floor or for an empty index.</param>
    /// <param name="SkippedReason">Non-null means not measured, so bloat is unknown, not zero (#3153).</param>
    /// <param name="CaptureTime">When the kept row was collected. On a measured row it can be most of a rotation pass old,
    /// so show it beside the density.</param>
    public sealed record PgIndexBloatRow(
        string? DatabaseName,
        string? SchemaName,
        string? TableName,
        string? IndexName,
        long IndexBytes,
        int? TreeLevel,
        long? EmptyPages,
        long? DeletedPages,
        double? AvgLeafDensity,
        double? LeafFragmentation,
        long? EstimatedReclaimableBytes,
        string? SkippedReason,
        /// <summary><c>estimated</c>, <c>measured</c>, or <c>skipped</c> for a row with neither figure.</summary>
        string? MeasurementKind,
        double? EstBloatPct,
        long? IndexPages,
        long? TableRows,
        int? Fillfactor,
        long? EstTupleBytes,
        long? EstLeafPages,
        bool? PgstattupleAvailable,
        DateTime CaptureTime)
    {
        /// <summary>
        /// True when this row came from the statistics estimate rather than from <c>pgstatindex</c>.
        /// </summary>
        public bool IsEstimate =>
            string.Equals(MeasurementKind, "estimated", StringComparison.Ordinal);

        /// <summary>
        /// When this index was exactly measured, or null. Not <see cref="CaptureTime"/>, which on a labelled row is the
        /// label's time (#3153). Tests provenance too: an estimate also has no <see cref="SkippedReason"/> (#3234).
        /// </summary>
        public DateTime? MeasuredAt =>
            SkippedReason is null && !IsEstimate ? CaptureTime : null;

        /// <summary>
        /// When this index was estimated, or null when this row is not a successful estimate. Exactly one of this and
        /// <see cref="MeasuredAt"/> is non-null on a row that carries an answer, and neither on a row that carries a reason.
        /// </summary>
        public DateTime? EstimatedAt =>
            SkippedReason is null && IsEstimate ? CaptureTime : null;

        /// <summary>
        /// The exact <c>pgstatindex</c> call for this index, with <c>CREATE EXTENSION</c> first when pgstattuple is missing.
        /// Built from schema and index name, since the oid does not survive dump and restore. The only route for partial or
        /// deduplicated indexes.
        /// </summary>
        public string ExactMeasurementCommand
        {
            get
            {
                /* TWO levels of escaping, and both are load-bearing rather than defensive.
                   pgstatindex takes regclass, whose TEXT input parses like an SQL identifier: an unquoted
                   part is folded to lower case, so a camelCase or reserved-word index resolves to the wrong
                   object or to none. And a name created through a double-quoted CREATE INDEX may contain
                   almost any character INCLUDING a single quote, which would close the outer literal and
                   append whatever follows to a command an operator is being invited to paste into a
                   privileged session. So each part is quoted as an identifier (doubling any embedded
                   double quote, which is quote_ident's rule) and the assembled name is then escaped for
                   the string literal it sits inside (doubling any single quote). */
                var literal = PgIdentifier.Qualify(SchemaName, IndexName);

                return PgstattupleAvailable == false
                    ? $"CREATE EXTENSION pgstattuple; SELECT * FROM pgstatindex('{literal}');"
                    : $"SELECT * FROM pgstatindex('{literal}');";
            }
        }
    }

    /* DISTINCT ON the index identity gives one row per index in one pass. The outer ORDER BY then ranks
       for reading, which the inner one cannot do.

       THE MEASURED ROW WINS, and only then the newest (#3153). Since the collector rotates which indexes it
       measures, every index gets a row on every cycle and most of those rows are LABELS - so plain
       collection_time DESC returns the newest LABEL and throws away a real measurement sitting a few days
       back in the same window. Measured on a two-cycle store: an index measured at 72.5% density on day one
       came back on day two with no density at all and a rotation-cursor reason, because day two's row was
       newer. That turns the whole rotation mechanism into something an operator cannot see - the read would
       only ever show the LAST cycle's measured set, which is what it showed before rotation existed.

       So the row kept per index is the newest MEASUREMENT if the window holds one, and the newest label
       otherwise - an index the window never measured still arrives with its reason, and still sorts to the
       top. CaptureTime therefore means "when this index was last MEASURED" on a measured row, and it can
       legitimately predate the last collection by most of a pass; the surfaces state that, because a density
       presented without its age is a claim about now that it is not.

       The whole row travels together on purpose. estimated_reclaimable_bytes is index_bytes scaled by the
       density shortfall, so pairing today's size with an older density would compute a figure that describes
       no state the index was ever in. Taking the measured row keeps size, density and estimate internally
       consistent, at the cost of showing a size that may have grown since - which the timestamp discloses.

       database_name leads the distinct key (#2599) - this collector runs once per database, and an index
       name is only unique within one, so without it the newest collection_time silently picks which
       database's copy of a shared schema the grid shows.

       The reclaimable estimate uses GREATEST(0, ...) so an index measuring ABOVE the healthy floor reports
       zero rather than a negative saving - which is a real case, since freshly built indexes measured up to
       91.48.

       NULLIF guards the division: a density of 0 is not something pgstatindex returns for a live index, but
       a divide-by-zero would turn one odd row into a failed read for the whole grid.

       THE THIRD STATE OF A FLOAT COLUMN (#3121). pgstatindex reports avg_leaf_density and
       leaf_fragmentation as NaN for an EMPTY b-tree index - verified on PostgreSQL 18.6 against a real index
       on a table with no rows, which is an entirely ordinary object (a fresh partition, a table whose rows
       were all deleted, a constraint index on an unpopulated table). avg_leaf_density is double precision in
       the store, so NaN is representable, persists, and is re-read on every later call. An IS NULL guard
       alone is not enough here, and it is not enough for a reason its own vocabulary hides: "handle the
       missing case" covers two of the three states a float column has, and a NaN that reaches the ::bigint
       cast below raises 22003, which fails the WHOLE read rather than the row.

       NULLIF(x, 'NaN'::double precision) is the whole normalisation, and it turns on a PostgreSQL semantic
       that is the opposite of the C one: NaN compares EQUAL to itself here, so nullif catches it and
       IS NOT DISTINCT FROM would too, while an IEEE-style self-inequality check (x <> x) is false and
       catches nothing. It is identity on a real density and on NULL, so the two states that already worked
       are untouched.

       Normalising is not optional decoration on the density columns themselves: a NaN that clears the SQL
       still reaches System.Text.Json, whose default number handling REJECTS NaN, so it would take down the
       MCP read and the web page one layer up from the cast. Nothing may leave this read as NaN.

       AN EMPTY INDEX REPORTS 0 RECLAIMABLE, NOT NULL. NULL in this column means "not measured" - that is
       what a skipped row carries, and the read hoists those to the top on the strength of it. An empty
       index WAS measured, and what was measured is that it holds nothing to reclaim, so it takes the same 0
       an above-floor index takes and ranks where a 0 belongs. Reporting NULL would sort it among the
       unmeasured and claim its bloat was unknown when it is known to be nil.

       THE ESTIMATE IS COMPUTED ONCE, in the inner scope, and the outer projection and the outer ORDER BY
       both reference that one column. Two copies of the expression would be a correctness hazard rather
       than a duplication: they have to agree, and the failure of a disagreement is the ordering raising
       while the projection succeeds - a read that half works, for a reason no reader could see. One
       expression cannot drift from itself. */
    public const string PgIndexBloatSql = $"""
        WITH {PgCurrentCapture.IndexBloatCte}
        SELECT database_name, schema_name, table_name, index_name, index_bytes, tree_level,
               empty_pages, deleted_pages,
               NULLIF(avg_leaf_density, 'NaN'::double precision) AS avg_leaf_density,
               NULLIF(leaf_fragmentation, 'NaN'::double precision) AS leaf_fragmentation,
               estimated_reclaimable_bytes,
               skipped_reason,
               measurement_kind,
               est_bloat_pct, index_pages, table_rows, fillfactor, est_tuple_bytes, est_leaf_pages,
               pgstattuple_available,
               collection_time
        FROM (
            SELECT DISTINCT ON (database_name, schema_name, table_name, index_name)
                   database_name, schema_name, table_name, index_name, index_bytes, tree_level,
                   empty_pages, deleted_pages, avg_leaf_density, leaf_fragmentation,
                   /* ONE expression serving two row kinds. A row written since #3234 carries the
                      collector's own est_reclaimable_bytes; the store also holds 90 days of exact
                      pgstatindex rows written before it, which carry a density instead. COALESCE picks
                      whichever exists, and it is correct in all three states rather than by luck: an
                      estimated row that PASSED its gate has the stored figure, an estimated row that was
                      suppressed has NULL on both sides and stays NULL because unknown is not zero, and a
                      historical measured row falls through to the density derivation below. */
                   COALESCE(
                       est_reclaimable_bytes,
                       CASE
                           WHEN avg_leaf_density IS NULL THEN NULL
                           WHEN avg_leaf_density = 'NaN'::double precision THEN 0::bigint
                           ELSE GREATEST(
                               0,
                               (index_bytes * (90.0 - avg_leaf_density) / NULLIF(90.0, 0))::bigint)
                       END) AS estimated_reclaimable_bytes,
                   /* The discriminator, and it is not cosmetic: a NULL avg_leaf_density means this row was
                      ESTIMATED, not that an exact measurement came back empty, and those two readings lead
                      an operator to opposite conclusions. Keyed on est_tuple_bytes rather than on the
                      density, because the estimate populates it even when the gate suppresses the answer -
                      so it distinguishes the row's PROVENANCE rather than its outcome. */
                   CASE WHEN est_tuple_bytes IS NOT NULL THEN 'estimated'
                        WHEN skipped_reason IS NOT NULL AND avg_leaf_density IS NULL THEN 'skipped'
                        ELSE 'measured' END
                       AS measurement_kind,
                   est_bloat_pct, index_pages, table_rows, fillfactor, est_tuple_bytes, est_leaf_pages,
                   pgstattuple_available,
                   skipped_reason, collection_time,
                   max(collection_time) OVER (PARTITION BY database_name, schema_name, table_name, index_name) AS last_seen
            FROM pg_index_bloat
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            ORDER BY database_name, schema_name, table_name, index_name,
                     (skipped_reason IS NULL) DESC, collection_time DESC
        ) AS latest
        /* THE ANSWERED-ONLY GATE, and it sits OUTSIDE the DISTINCT ON scope (#3424).

           THE TWO PLACEMENTS RETURN THE SAME ROWS, and saying otherwise was wrong: the inner tie-break
           already prefers an answered row over a newer label, so filtering before the distinct keeps each
           index's newest ANSWERED row and filtering after it keeps the same row. Measured by moving the
           predicate inside and watching every assertion stay green.

           It belongs out here because of COUPLING rather than behaviour. The inner scope defines which row
           REPRESENTS each index, and PgIndexBloatCoverageTests pins that definition to be the same text the
           coverage census uses - so the census and the grid cannot disagree, index by index, about what is
           current. A caller-controlled predicate inside that scope makes the two texts diverge while the
           pin, which compares the distinct key and the tie-break, still passes. The equivalence above then
           becomes load-bearing and undefended: it survives only while the tie-break prefers answered rows,
           and nothing would fail if that changed. A presentation filter applied after the representative
           row has been chosen cannot acquire that dependency, and a pin asserts no parameter enters the
           inner scope.

           Default FALSE at every caller, so the answerless-first order below is what an unasked-for read
           still gets - #3278's sort is the thing that stops an unmeasured index reading as a clean one, and
           this parameter exists to give the answers a route rather than to demote it. */
        WHERE (NOT $5 OR latest.skipped_reason IS NULL)
        /* Present in the newest run (#12636), whichever of its rows represents it. */
        AND   latest.last_seen > {PgCurrentCapture.CutSql}
        /* Unmeasured first - a skipped index is the likeliest big win and must not be ranked below measured
           ones by a reclaimable figure it does not have. Then by reclaimable bytes, never by density: a
           small index at 40% is worth nothing next to a large one at 70%.

           Under the gate above the first key is constant false, so the remaining keys are the ranking on
           their own: reclaimable bytes descending over the answered population, which is the order #3424
           asks for and needs no second ORDER BY to obtain. */
        ORDER BY (skipped_reason IS NOT NULL) DESC,
                 latest.estimated_reclaimable_bytes DESC NULLS LAST,
                 index_bytes DESC
        LIMIT $4
        """;

    /// <summary>
    /// One group of the coverage counts: whether the collector ran, and the indexes and bytes for one stored reason and
    /// provenance.
    /// </summary>
    /// <param name="EvidenceCollectorRan">Whether <c>pg_index_bloat</c> recorded a successful run in the evidence window.
    /// A run, not a row count: zero rows means the server has no btree index. Repeated on every group.</param>
    /// <param name="SkippedReason">The collector's stored text, or null for a trusted index. The only trust predicate:
    /// <c>est_tuple_bytes</c> is populated even on suppressed rows.</param>
    /// <param name="IsEstimate">Statistics model, or a retained <c>pgstatindex</c> measurement. Read only with
    /// <paramref name="SkippedReason"/>.</param>
    public readonly record struct PgIndexBloatCoverageGroup(
        bool EvidenceCollectorRan,
        string? SkippedReason,
        bool IsEstimate,
        long IndexCount,
        long IndexBytes);

    /// <summary>
    /// <see cref="EnumeratedCollectorDriver.FreshnessSuccessStatuses"/> as a SQL <c>IN</c> list, built from the shared list so the bar
    /// for valid evidence matches the freshness reads and the self-alert evaluator. Every element is a compile-time constant, never
    /// operator input.
    /// </summary>
    private static readonly string EvidenceStatusList = string.Join(
        ", ",
        EnumeratedCollectorDriver.FreshnessSuccessStatuses.Select(status => "'" + status + "'"));

    /* THE LATEST ROW PER INDEX, with the SAME tie-break the row read uses - (skipped_reason IS NULL) DESC
       before collection_time DESC. Not a coincidence and not copied for tidiness: this census decides
       whether an index counts as answered, and the row read decides what it displays for that index. If the
       two disagreed about which of an index's rows is current, the census would publish a trusted count the
       grid beside it contradicts, index by index, with nothing that fails.

       DISTINCT ON is what makes it a POPULATION rather than a history. pg_index_bloat writes every btree on
       every cycle, so a plain aggregate over a 48-hour window counts each index once per run and would
       report double the server's index count and double its footprint - a denominator wrong in the
       direction that makes coverage look better than it is.

       database_name leads the key (#2599): this collector runs once per database and an index name is only
       unique within one, so without it a shared schema's copies collapse into whichever collected last.

       THE PROBE IS A SINGLE-ROW RELATION THE GROUPS HANG OFF, via LEFT JOIN ... ON true. That is the whole
       reason one statement can carry a scalar and a variable-length breakdown: a server whose collector ran
       and stored NOTHING still returns one row carrying the probe, where an inner join would drop exactly
       the row that separates "no indexes" from "no evidence". EXISTS rather than count(*) because only the
       zero test is read.

       AND IT COUNTS ONLY RUNS THAT SUCCEEDED, which is not a detail here. Measured on a live Aurora target
       on 2026-09-10 this collector recorded 7 runs in seven days and 3 of them ERRORED - one a 300-second
       client-side command deadline that stored nothing at all. An unfiltered probe on a window landing on
       such a cycle would say "it ran" over zero rows, and the classifier would answer NoCandidates,
       "nothing to fix", on a server whose collector is timing out. That is this issue's own false innocence
       relocated into the collector's health. The status set comes from
       EnumeratedCollectorDriver.FreshnessSuccessStatuses rather than being retyped.

       GROUPING ON THE REASON PROSE, then keying it in C#. The reason is a 250-character paragraph repeated
       on every row - 2,954 identical copies in the fleet's largest bucket - so grouping first reduces it to
       at most a dozen rows, and the classifier maps prose to a short stable key with an Unrecognized arm for
       text this build does not know. Keying in SQL instead would put the marker list in two places.

       $1 server_id, $2 window start, $3 window end. */
    public static readonly string CoverageEvidenceSql = @"
WITH " + PgCurrentCapture.IndexBloatCte + @",
latest AS (
    SELECT DISTINCT ON (database_name, schema_name, table_name, index_name)
           index_bytes, skipped_reason, est_tuple_bytes,
           max(collection_time) OVER (PARTITION BY database_name, schema_name, table_name, index_name) AS last_seen
    FROM pg_index_bloat
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    ORDER BY database_name, schema_name, table_name, index_name,
             (skipped_reason IS NULL) DESC, collection_time DESC
),
probe AS (
    SELECT EXISTS (
        SELECT 1
        FROM collection_log
        WHERE server_id = $1
        AND   collector_name = 'pg_index_bloat'
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   status IN (" + EvidenceStatusList + @")
    ) AS evidence_collector_ran
),
grouped AS (
    SELECT latest.skipped_reason                              AS skipped_reason,
           (latest.est_tuple_bytes IS NOT NULL)               AS is_estimate,
           count(*)::bigint                                   AS index_count,
           COALESCE(sum(latest.index_bytes), 0)::bigint       AS index_bytes
    FROM latest
    WHERE latest.last_seen > " + PgCurrentCapture.CutSql + @"
    GROUP BY latest.skipped_reason, (latest.est_tuple_bytes IS NOT NULL)
)
SELECT probe.evidence_collector_ran,
       grouped.skipped_reason,
       grouped.is_estimate,
       grouped.index_count,
       grouped.index_bytes
FROM probe
LEFT JOIN grouped ON true";

    /// <summary>
    /// The coverage verdict (#3278): what share of this server's btree footprint has an answer, by count and bytes.
    /// A failed evidence read answers <see cref="PgIndexBloatCoverageArm.Undetermined"/>, not a throw. The evidence
    /// span starts at <see cref="EvidenceStart"/> whatever window the caller read.
    /// </summary>
    /// <param name="endUtc">Where the caller's read ends, anchoring the evidence window (<c>as_of</c>).</param>
    /// <param name="returnedRows">Rows the caller's read returned, reported separately and never divided into a
    /// population figure.</param>
    public static async Task<PgIndexBloatCoverageVerdict> GetCoverageVerdictAsync(
        NpgsqlDataSource postgres, int serverId, DateTime endUtc, int returnedRows,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        try
        {
            var groups = await GetCoverageEvidenceAsync(
                postgres, serverId, EvidenceStart(endUtc), endUtc, cancellationToken);

            var estimated = default(PgIndexBloatTally);
            var exactlyMeasured = default(PgIndexBloatTally);
            var suppressed = new List<PgIndexBloatSuppressionBucket>();

            foreach (var group in groups)
            {
                var tally = new PgIndexBloatTally(group.IndexCount, group.IndexBytes);

                /* skipped_reason, and nothing else. A group's IsEstimate says where its figure CAME FROM
                   and never whether there is one - est_tuple_bytes is populated on every suppressed row in
                   every bucket, so splitting on provenance first would file 6,680 answerless indexes as
                   estimates. */
                if (group.SkippedReason is null)
                {
                    if (group.IsEstimate)
                    {
                        estimated += tally;
                    }
                    else
                    {
                        exactlyMeasured += tally;
                    }

                    continue;
                }

                suppressed.Add(new PgIndexBloatSuppressionBucket(
                    PgIndexBloatCoverage.Bucket(group.SkippedReason),
                    group.IndexCount,
                    group.IndexBytes,
                    group.SkippedReason));
            }

            return PgIndexBloatCoverage.Classify(
                groups.Count > 0 && groups[0].EvidenceCollectorRan,
                estimated,
                exactlyMeasured,
                suppressed,
                returnedRows);
        }
        catch (Exception)
        {
            return PgIndexBloatCoverage.EvidenceUnreadable(returnedRows);
        }
    }

    /// <summary>
    /// The evidence lookback: a fixed span ending at <paramref name="endUtc"/>, not the caller's window. A short window
    /// can miss a daily collector's runs, and a long one scans more chunks. The span is
    /// <see cref="PgIndexBloatCoverage.EvidenceHours"/>.
    /// </summary>
    internal static DateTime EvidenceStart(DateTime endUtc) =>
        endUtc.AddHours(-PgIndexBloatCoverage.EvidenceHours);

    /// <summary>The raw census groups, for callers that want the figures rather than the sentence.</summary>
    public static async Task<List<PgIndexBloatCoverageGroup>> GetCoverageEvidenceAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var groups = new List<PgIndexBloatCoverageGroup>();
        await using var command = postgres.CreateCommand(CoverageEvidenceSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the bind, for the reason the row read below documents: Kind=Utc infers
           timestamptz and the comparison against these naive columns then resolves at the store session's
           TimeZone, which east of UTC slides the window off the data. An evidence read that silently
           returned nothing would answer Undetermined on a server that has the evidence. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            groups.Add(new PgIndexBloatCoverageGroup(
                EvidenceCollectorRan: !reader.IsDBNull(0) && reader.GetBoolean(0),
                SkippedReason: reader.IsDBNull(1) ? null : reader.GetString(1),
                /* NULL on the probe-only row a server with no stored rows produces, which is neither
                   provenance - so it must not default to the estimate arm and be counted as an answer. The
                   count and bytes are null on that row too, so it contributes nothing either way. */
                IsEstimate: !reader.IsDBNull(2) && reader.GetBoolean(2),
                IndexCount: reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                IndexBytes: reader.IsDBNull(4) ? 0 : reader.GetInt64(4)));
        }

        return groups;
    }

    /// <param name="answeredOnly">Drop the indexes the window holds no answer for (#3424). A filter, not a reorder,
    /// so a limit cannot hide the unanswered rows (#3278). The default keeps unanswered-first order.
    /// <see cref="GetCoverageVerdictAsync"/> ignores it, so the denominator is the same.</param>
    public static async Task<List<PgIndexBloatRow>> GetPgIndexBloatAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        bool answeredOnly = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgIndexBloatRow>();
        await using var command = postgres.CreateCommand(PgIndexBloatSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the BIND, same convention as every other PostgreSQL read here: Npgsql
           does not reject Kind=Utc, it infers timestamptz, and PostgreSQL then resolves the comparison
           against these NAIVE timestamp columns at the store session's TimeZone — so east of UTC the window
           slides off the data and the read returns nothing at all. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        /* $5, appended rather than inserted: renumbering the existing four would be a silent re-aim if any
           one of them were missed, and the compiler cannot see a parameter index inside a string. */
        command.Parameters.AddWithValue(answeredOnly);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgIndexBloatRow(
                DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
                SchemaName: reader.IsDBNull(1) ? null : reader.GetString(1),
                TableName: reader.IsDBNull(2) ? null : reader.GetString(2),
                IndexName: reader.IsDBNull(3) ? null : reader.GetString(3),
                IndexBytes: reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                TreeLevel: reader.IsDBNull(5) ? null : reader.GetInt32(5),
                EmptyPages: reader.IsDBNull(6) ? null : reader.GetInt64(6),
                DeletedPages: reader.IsDBNull(7) ? null : reader.GetInt64(7),
                AvgLeafDensity: reader.IsDBNull(8) ? null : reader.GetDouble(8),
                LeafFragmentation: reader.IsDBNull(9) ? null : reader.GetDouble(9),
                EstimatedReclaimableBytes: reader.IsDBNull(10) ? null : reader.GetInt64(10),
                SkippedReason: reader.IsDBNull(11) ? null : reader.GetString(11),
                MeasurementKind: reader.IsDBNull(12) ? null : reader.GetString(12),
                EstBloatPct: reader.IsDBNull(13) ? null : reader.GetDouble(13),
                IndexPages: reader.IsDBNull(14) ? null : reader.GetInt64(14),
                TableRows: reader.IsDBNull(15) ? null : reader.GetInt64(15),
                Fillfactor: reader.IsDBNull(16) ? null : reader.GetInt32(16),
                EstTupleBytes: reader.IsDBNull(17) ? null : reader.GetInt64(17),
                EstLeafPages: reader.IsDBNull(18) ? null : reader.GetInt64(18),
                PgstattupleAvailable: reader.IsDBNull(19) ? null : reader.GetBoolean(19),
                CaptureTime: reader.IsDBNull(20)
                    ? default
                    : DateTime.SpecifyKind(reader.GetDateTime(20), DateTimeKind.Utc)));
        }

        return rows;
    }
}
