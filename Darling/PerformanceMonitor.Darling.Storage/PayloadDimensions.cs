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
using System.IO;
using System.IO.Compression;
using System.Security.Cryptography;
using System.Text;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The hash-keyed dimension tables that hold query_stats' / procedure_stats' large text payloads
/// ONCE instead of inline on every collected row (#1767).
///
/// <para>Measured on a production field instance: query_stats (176 GB) and procedure_stats (58 GB)
/// were 94% of a 250 GB store, and 99.9% of a COMPRESSED query_stats chunk was the text/plan TOAST —
/// columnar compression crushes the monitoring numerics (665x) but TOAST compression is byte-level
/// and has no cross-row awareness, so re-collecting the same cached plan every cycle stores it again
/// every cycle. A dedup PoC over a real 1-hour window (514,896 rows) measured 3,166 MB of inline
/// payload collapsing to ~23 MB — and the ratio IMPROVES as the window widens, because distinct
/// plans grow far slower than rows.</para>
///
/// <para><b>The key is a CONTENT digest, not one of SQL Server's hash columns.</b> That is a
/// deliberate departure from the issue's sketch, for three reasons the alternatives cannot satisfy:
/// <list type="number">
/// <item><c>query_plan_hash</c> is a plan-SHAPE hash. The same shape recompiled with different
/// sniffed parameter values carries the same hash and DIFFERENT XML, so a shape-keyed dim with
/// ON CONFLICT DO NOTHING would pin the first XML forever and serve stale
/// <c>ParameterCompiledValue</c>s — the single most diagnostic part of a plan for this product.</item>
/// <item><c>query_hash</c> is a query-SHAPE hash: literal variants collapse, pinning one arbitrary
/// literal set forever, where every reader today shows the LATEST text.</item>
/// <item><c>plan_handle</c> does not determine the XML at all. query_stats captures the STATEMENT
/// plan via <c>dm_exec_text_query_plan(plan_handle, statement_start_offset, statement_end_offset)</c>
/// and the offsets are not stored; this codebase already recorded that exact failure — "keying on
/// plan_handle alone cross-contaminated multi-statement plans (one plan_handle, many statements at
/// different offsets)" (QueryStatsCollector's delta key).</item>
/// </list>
/// A content digest is correct by construction and rests on no SQL Server cache-internals
/// assumption. It costs two <c>bytea</c> columns per query_stats row (~1% of the payload it
/// removes) and preserves the dedup ratio, because the repetition being collapsed comes from
/// re-collecting the SAME cached plan each cycle — byte-identical XML, hence one digest.</para>
///
/// <para><b>Migration is ZERO-REWRITE</b> (the ~234 GB payload rewrite rejected in #1759): the dims
/// and the new writer ship, the inline columns REMAIN, and new rows simply leave them NULL. Every
/// reader coalesces the inline column with the dim join for the transition, and raw retention ages
/// the inline copies out on its own. Dropping the columns is a later, separate decision.</para>
/// </summary>
public static class PayloadDimensions
{
    /// <summary>One diverted payload column: where it lives, and where its content goes instead.</summary>
    /// <param name="TargetTable">The fact table whose collector emits this payload column.</param>
    /// <param name="PayloadColumn">The inline column name in the collector definition (kept, written NULL on new rows).</param>
    /// <param name="DimTable">The dimension table that stores the content once, keyed by digest.</param>
    /// <param name="DigestColumn">The fact column carrying the digest that resolves back to <paramref name="DimTable"/>.</param>
    public sealed record PayloadDimension(
        string TargetTable,
        string PayloadColumn,
        string DimTable,
        string DigestColumn);

    /// <summary>The dimension table holding distinct query text, keyed by its content digest.</summary>
    public const string QueryTextDimTable = "query_text_dim";

    /// <summary>The dimension table holding distinct plan XML, keyed by its content digest.</summary>
    public const string QueryPlanDimTable = "query_plan_dim";

    /// <summary>The digest primary-key column both dimension tables share.</summary>
    public const string DigestColumn = "digest";

    /// <summary>
    /// How stale a dimension row's <see cref="LastSeenColumn"/> may be before a re-sighting refreshes it
    /// (both the <c>WHERE NOT EXISTS</c> pre-filter and the <c>ON CONFLICT ... WHERE</c> guard in
    /// <see cref="UpsertSql"/>, for every dimension table). Widened from 1 hour to 6 (#4503): measured on
    /// one production store, <c>query_plan_dim</c> took 894,656 non-HOT touches in 71 hours under the
    /// 1-hour guard — <c>last_seen</c> is indexed, so the update cannot go HOT — at ~42 KB of WAL per row
    /// (4.87 M full-page images against a large, scattered heap). The guard already caps a continuously-seen
    /// plan to 24 touches a day; widening it to 6 hours caps the same plan to 4. It must stay no wider than
    /// <see cref="DarlingRetention.ComputeDimensionCutoff"/>'s trailing margin, which reserves room for
    /// exactly this staleness — see that method's summary.
    /// </summary>
    public const int LastSeenRefreshGuardHours = 6;

    /// <summary>
    /// The GC watermark column both dimension tables share — the newest collection that referenced
    /// this content.
    ///
    /// <para>It exists because the obvious sweep (delete dim rows no live fact references) is an
    /// anti-join against two hypertables per dim row and is not affordable at this size. The write
    /// path stamps last_seen on every cycle that references a digest, so it is never older than the
    /// newest fact row pointing at it: once it falls past the fact tables' own retention horizon,
    /// every fact that could reference this content has already been purged. That turns the sweep
    /// into an indexed range scan on this column. DarlingRetention runs it, through the same
    /// time-sliced DELETE every other purge uses.</para>
    ///
    /// <para>Bounded rather than kept forever because the worst case compounds: ~23 MB/hour of
    /// distinct plans on the measured field instance is ~552 MB/day, ~16.6 GB/month, ~200 GB/year
    /// if nothing ever expires — a store that would eventually re-create the problem this change
    /// exists to solve.</para>
    /// </summary>
    public const string LastSeenColumn = "last_seen";

    /// <summary>
    /// Every diverted payload column, across both fact tables. <c>procedure_stats</c> deliberately
    /// has no text entry: it has no <c>query_text</c> column at all (verified against
    /// ProcedureStatsCollector.PayloadColumns) — its entire payload share is plan XML. Both fact
    /// tables share ONE plan dimension: identical plan XML collected from two different DMVs, or
    /// from two different servers running the same vendor application, is the same content and
    /// stores once fleet-wide.
    /// </summary>
    public static readonly IReadOnlyList<PayloadDimension> All = new[]
    {
        new PayloadDimension("query_stats", "query_text", QueryTextDimTable, "query_text_digest"),
        new PayloadDimension("query_stats", "query_plan_xml", QueryPlanDimTable, "query_plan_digest"),
        new PayloadDimension("procedure_stats", "query_plan_xml", QueryPlanDimTable, "query_plan_digest"),
    };

    /// <summary>The distinct dimension tables, in creation order.</summary>
    public static readonly IReadOnlyList<string> DimTables = new[] { QueryTextDimTable, QueryPlanDimTable };

    /// <summary>
    /// Per dim-feeding fact table, the SQL predicate "this row carries any payload digest" — the OR of
    /// that table's digest columns from <see cref="All"/>, in declaration order. The #1795 measured GC
    /// bound probes <c>min(collection_time)</c> under EXACTLY this predicate, and the V39 partial
    /// indexes are declared with EXACTLY this predicate, so the probe stays an index-edge read instead
    /// of an oldest-chunk walk. Derived from the map rather than restated so a new dimension column
    /// lands in the probe the day it lands in <see cref="All"/> — and a pin test holds the V39 DDL to
    /// these strings so the index predicate can never drift from the probe's.
    /// </summary>
    public static IReadOnlyDictionary<string, string> DigestPredicateByTable { get; } =
        All.GroupBy(d => d.TargetTable, StringComparer.Ordinal)
           .ToDictionary(
                g => g.Key,
                g => string.Join(" OR ", g.Select(d => d.DigestColumn + " IS NOT NULL").Distinct()),
                StringComparer.Ordinal);

    /// <summary>The diverted columns for one fact table (empty for every table that has none).</summary>
    public static IReadOnlyList<PayloadDimension> ForTable(string targetTable)
        => All.Where(d => string.Equals(d.TargetTable, targetTable, StringComparison.Ordinal)).ToArray();

    /// <summary>The payload column a dimension table stores (the content, not the key).</summary>
    public static string PayloadColumnOf(string dimTable)
        => dimTable switch
        {
            QueryTextDimTable => "query_text",
            QueryPlanDimTable => "query_plan_xml",
            _ => throw new ArgumentOutOfRangeException(nameof(dimTable), dimTable, "Not a payload dimension table"),
        };

    /// <summary>
    /// Maps a collector's PAYLOAD COLUMN INDEX to the dimension that column diverts into — the
    /// contract the binary-COPY write path runs on, where column ORDER is everything. Derived from
    /// the shared collector definition by NAME so a column reorder cannot silently misroute a
    /// payload, and it THROWS when a declared dimension's column is absent: renaming
    /// <c>query_text</c> in the shared definition must break the build loudly, because the silent
    /// failure mode is that diversion quietly stops and every row goes back to storing its payload
    /// inline — the exact 94%-of-the-store defect this file exists to remove, reintroduced with no
    /// error anywhere.
    /// </summary>
    public static IReadOnlyDictionary<int, PayloadDimension> DiversionPlanFor(ICollectorSchemaInfo schema)
    {
        if (schema is null)
        {
            throw new ArgumentNullException(nameof(schema));
        }

        var dimensions = ForTable(schema.TargetTable);
        if (dimensions.Count == 0)
        {
            return EmptyPlan;
        }

        var plan = new Dictionary<int, PayloadDimension>(dimensions.Count);
        foreach (var dimension in dimensions)
        {
            var index = -1;
            for (var i = 0; i < schema.PayloadColumns.Count; i++)
            {
                if (string.Equals(schema.PayloadColumns[i].Name, dimension.PayloadColumn, StringComparison.Ordinal))
                {
                    index = i;
                    break;
                }
            }

            if (index < 0)
            {
                throw new InvalidOperationException(
                    $"Payload dimension '{dimension.DimTable}' expects column '{dimension.PayloadColumn}' on " +
                    $"'{schema.TargetTable}', which the collector definition no longer declares. Update " +
                    $"{nameof(PayloadDimensions)}.{nameof(All)} — leaving it stale silently stops diverting and " +
                    "stores the full payload inline on every row again (#1767).");
            }

            plan[index] = dimension;
        }

        return plan;
    }

    private static readonly IReadOnlyDictionary<int, PayloadDimension> EmptyPlan =
        new Dictionary<int, PayloadDimension>();

    /// <summary>The byte length of a <see cref="Digest"/> (SHA-256).</summary>
    public const int DigestLengthBytes = 32;

    /// <summary>
    /// The content digest: SHA-256 over the UTF-8 bytes of the payload EXACTLY as it would have been
    /// stored inline — i.e. after <c>PgCollectorRowWriter.StripEmbeddedNuls</c>, so the digest keys
    /// the bytes the dim actually holds. Callers must strip before hashing; the write path funnels
    /// both through one place so they cannot drift.
    /// </summary>
    public static byte[] Digest(string payload)
    {
        if (payload is null)
        {
            throw new ArgumentNullException(nameof(payload));
        }

        return SHA256.HashData(Encoding.UTF8.GetBytes(payload));
    }

    /// <summary>
    /// The dimension table whose CONTENT is stored gzip-compressed (#2069): plan XML measured 14.0×
    /// under gzip against lz4-TOAST's 8.9× on live content — 101 GB of the production store was this
    /// one table. Query text stays uncompressed (21 MB total; 1.5× ratio; not worth reader churn).
    /// The digest is ALWAYS computed over the UNCOMPRESSED text (see <see cref="Digest"/>), so
    /// content identity is stable across the format change and a digest written by an old build
    /// matches the same plan written by a new one.
    /// </summary>
    public const string CompressedContentDimTable = QueryPlanDimTable;

    /// <summary>The compressed-content column added beside the legacy text column (#2069):
    /// new rows carry gzip bytes here and NULL text; pre-upgrade rows keep text; readers take
    /// gz-if-present-else-text and the GC ages the text era out within its window.</summary>
    public const string CompressedContentColumn = "query_plan_gz";

    /// <summary>Gzips dimension content for storage (#2069) — CompressionLevel.Optimal, measured
    /// 14.0× on live plan XML at ~10 MB/s single-threaded (write-path cost is minutes of one core
    /// per hour at peak intake).</summary>
    public static byte[] CompressContent(string payload)
    {
        if (payload is null)
        {
            throw new ArgumentNullException(nameof(payload));
        }

        using var output = new MemoryStream();
        using (var gzip = new GZipStream(output, CompressionLevel.Optimal, leaveOpen: true))
        {
            var bytes = Encoding.UTF8.GetBytes(payload);
            gzip.Write(bytes, 0, bytes.Length);
        }

        return output.ToArray();
    }

    /// <summary>Inflates stored dimension content (#2069). Null in, null out — the reader's
    /// gz-else-text coalesce handles the pre-upgrade era.</summary>
    public static string? DecompressContent(byte[]? compressed)
    {
        if (compressed is null || compressed.Length == 0)
        {
            return null;
        }

        using var input = new MemoryStream(compressed);
        using var gzip = new GZipStream(input, CompressionMode.Decompress);
        using var reader = new StreamReader(gzip, Encoding.UTF8);
        return reader.ReadToEnd();
    }

    /// <summary>
    /// The one resolution rule every plan reader applies: inline/dimension TEXT when the row still
    /// carries it (pre-V54 content), else the gzip bytes decompressed (post-V54 content), else null.
    /// Text-first is deliberate — a row can never carry both (the writer stores exactly one form),
    /// so the order only decides which column a mixed RESULT prefers, and text is free while gzip
    /// costs a decompression.
    /// </summary>
    public static string? ResolveContent(string? inlineText, byte[]? compressed)
        => inlineText ?? DecompressContent(compressed);

    /// <summary>The inner aliases of the routed read's subqueries. A caller's stamp alias must not be one of them.</summary>
    private static readonly string[] RoutedReadInnerAliases = ["pc", "d", "x"];

    private static void CheckRoutedReadAliases(string stampAlias, string digestExpr, string contentAlias)
    {
        if (string.IsNullOrWhiteSpace(stampAlias) || string.IsNullOrWhiteSpace(digestExpr) || string.IsNullOrWhiteSpace(contentAlias))
        {
            throw new ArgumentException("The routed plan content read needs a stamp alias, a digest expression and a content alias.");
        }

        if (RoutedReadInnerAliases.Contains(stampAlias, StringComparer.OrdinalIgnoreCase))
        {
            throw new ArgumentException(
                $"The stamp alias '{stampAlias}' is one the routed read's subqueries use for their own tables.", nameof(stampAlias));
        }
    }

    /// <summary>
    /// The routed read of a plan's content (#11516), written once so every reader takes the same form: the join to the plan's
    /// stamp (<c>collect.query_plan_dim_seen</c>) on <paramref name="digestExpr"/>, then a <c>LEFT JOIN LATERAL</c> that reads the
    /// content from where the stamp says it is. A stamp with a <c>content_day</c> probes the one partition of
    /// <c>collect.plan_content</c> that holds that day (the parent's partition pruning at run time, on the digest and the day), and
    /// a stamp with a NULL <c>content_day</c> probes <c>collect.query_plan_dim</c> by its primary key. Each branch is gated by a
    /// one-time filter on the stamp row, so a stamp reads exactly one table and the other branch is never reached.
    ///
    /// <para>The result is the joined subquery <paramref name="contentAlias"/> with the two content columns
    /// (<c>query_plan_xml</c>, <c>query_plan_gz</c>), resolved by <see cref="ResolveContent"/>. A digest with no stamp reads
    /// like a stamp with a NULL <c>content_day</c>: its <c>query_plan_dim</c> row when it has one. A stamp whose day has no partition
    /// and a stamp whose row is gone read NULL content, never an error. <c>LIMIT 1 OFFSET 0</c> keeps
    /// the probe a nested loop that stops at the first row, and a superseded copy of a digest in an older partition is never read
    /// because the stamp names the day.</para>
    ///
    /// <para><paramref name="stampAlias"/> is the alias the stamp join takes (and the caller may read its <c>content_day</c> and
    /// <c>last_seen</c>); it must not be <c>pc</c>, <c>d</c> or <c>x</c>, which the subqueries use. The text starts with a newline and
    /// ends without one, so a caller appends it to its <c>FROM</c> clause as it is.</para>
    /// </summary>
    public static string RoutedPlanContentLateral(string stampAlias, string digestExpr, string contentAlias = "c")
    {
        CheckRoutedReadAliases(stampAlias, digestExpr, contentAlias);
        var seen = PayloadDimensionSeen.TableName(QueryPlanDimTable);
        return
            $"\nLEFT JOIN {seen} AS {stampAlias} ON {stampAlias}.{DigestColumn} = {digestExpr}\n" +
            $"LEFT JOIN LATERAL\n" +
            $"(\n" +
            $"    SELECT x.query_plan_xml, x.{CompressedContentColumn}\n" +
            $"    FROM\n" +
            $"    (\n" +
            $"        SELECT pc.query_plan_xml, pc.{CompressedContentColumn} FROM {PlanContentPartitions.ParentTable} AS pc\n" +
            $"        WHERE {stampAlias}.{PlanContentPartitions.ContentDayColumn} IS NOT NULL AND pc.{DigestColumn} = {stampAlias}.{DigestColumn} AND pc.day = {stampAlias}.{PlanContentPartitions.ContentDayColumn}\n" +
            $"        UNION ALL\n" +
            $"        SELECT d.query_plan_xml, d.{CompressedContentColumn} FROM collect.{QueryPlanDimTable} AS d\n" +
            $"        WHERE {stampAlias}.{PlanContentPartitions.ContentDayColumn} IS NULL AND d.{DigestColumn} = {digestExpr}\n" +
            $"    ) AS x\n" +
            $"    LIMIT 1\n" +
            $"    OFFSET 0\n" +
            $") AS {contentAlias} ON true";
    }

    /// <summary>
    /// The routed read of a plan's content as three plain left joins (#11516), for a view whose readers mostly select no plan column:
    /// the stamp on <paramref name="digestExpr"/>, <c>collect.plan_content</c> on (digest, the stamp's <c>content_day</c>) and
    /// <c>collect.query_plan_dim</c> on digest when the stamp's <c>content_day</c> is NULL (a digest with no stamp counts as NULL). Each
    /// joined side is unique on its join columns (the stamp's and the legacy table's primary keys, <c>plan_content</c>'s unique index on
    /// (digest, day)), so the planner removes all three joins from a read that selects none of their columns, and a read that selects a
    /// plan column probes each by its key. A routed stamp reads <paramref name="routedAlias"/>, any other stamp or none reads
    /// <paramref name="legacyAlias"/>, and the one that is not read is all NULL, so <c>COALESCE(routed.col, legacy.col)</c> is the content
    /// <see cref="RoutedPlanContentLateral"/> returns. The text starts with a newline and ends without one.
    /// </summary>
    public static string RoutedPlanContentJoins(string stampAlias, string digestExpr, string routedAlias, string legacyAlias)
    {
        CheckRoutedReadAliases(stampAlias, digestExpr, routedAlias);
        if (string.IsNullOrWhiteSpace(legacyAlias))
        {
            throw new ArgumentException("The routed plan content joins need an alias for the legacy table.", nameof(legacyAlias));
        }

        var seen = PayloadDimensionSeen.TableName(QueryPlanDimTable);
        return
            $"\nLEFT JOIN {seen} AS {stampAlias} ON {stampAlias}.{DigestColumn} = {digestExpr}\n" +
            $"LEFT JOIN {PlanContentPartitions.ParentTable} AS {routedAlias} ON {routedAlias}.{DigestColumn} = {digestExpr} AND {routedAlias}.day = {stampAlias}.{PlanContentPartitions.ContentDayColumn}\n" +
            $"LEFT JOIN collect.{QueryPlanDimTable} AS {legacyAlias} ON {legacyAlias}.{DigestColumn} = {digestExpr} AND {stampAlias}.{PlanContentPartitions.ContentDayColumn} IS NULL";
    }

    /// <summary>
    /// The existence probe (#11516), joined as <see cref="RoutedPlanContentLateral"/> is and projecting <c>1 AS present</c> with <c>LIMIT 1</c>:
    /// <c>{contentAlias}.present IS NOT NULL</c> says the plan has content. A stamp with a <c>content_day</c> reads as present without a probe of
    /// the partition. A NULL-routed stamp, and a digest with no stamp, still probe <c>collect.query_plan_dim</c> by its key.
    /// A dangling stamp (its row gone after a restore or an operator's DROP) reads as present until the dangling-stamp sweep runs.
    /// </summary>
    public static string RoutedPlanContentExists(string stampAlias, string digestExpr, string contentAlias = "c")
    {
        CheckRoutedReadAliases(stampAlias, digestExpr, contentAlias);
        var seen = PayloadDimensionSeen.TableName(QueryPlanDimTable);
        return
            $"\nLEFT JOIN {seen} AS {stampAlias} ON {stampAlias}.{DigestColumn} = {digestExpr}\n" +
            $"LEFT JOIN LATERAL\n" +
            $"(\n" +
            $"    SELECT 1 AS present\n" +
            $"    FROM\n" +
            $"    (\n" +
            $"        SELECT 1 WHERE {stampAlias}.{PlanContentPartitions.ContentDayColumn} IS NOT NULL\n" +
            $"        UNION ALL\n" +
            $"        SELECT 1 FROM collect.{QueryPlanDimTable} AS d\n" +
            $"        WHERE {stampAlias}.{PlanContentPartitions.ContentDayColumn} IS NULL AND d.{DigestColumn} = {digestExpr}\n" +
            $"    ) AS x\n" +
            $"    LIMIT 1\n" +
            $") AS {contentAlias} ON true";
    }

    /// <summary>
    /// The CREATE TABLE for one dimension table. PLAIN PostgreSQL tables, deliberately NOT
    /// hypertables: they have no time axis to partition on, and a hypertable's unique constraint
    /// must include the partitioning column, which a content-keyed dim cannot satisfy. Being plain
    /// engine objects is also why they belong in a versioned migration, unlike the TimescaleDB
    /// objects that are runtime setup.
    /// </summary>
    public static string CreateDimTable(string dimTable)
    {
        var payloadColumn = PayloadColumnOf(dimTable);
        /* #2069: the compressed-content dim carries its bytea column from creation (fresh stores run
           V38's generated view, which references it) and its text column NULLABLE — new rows store
           gzip bytes only. Other dims keep the original NOT NULL text shape. */
        var contentColumns = string.Equals(dimTable, CompressedContentDimTable, StringComparison.Ordinal)
            ? $"    {payloadColumn} text NULL,\n" +
              $"    {CompressedContentColumn} bytea NULL,\n"
            : $"    {payloadColumn} text NOT NULL,\n";
        return
            $"CREATE TABLE IF NOT EXISTS {dimTable} (\n" +
            $"    {DigestColumn} bytea NOT NULL PRIMARY KEY,\n" +
            contentColumns +
            $"    {LastSeenColumn} timestamp NOT NULL\n" +
            ");\n" +
            $"CREATE INDEX IF NOT EXISTS idx_{dimTable}_last_seen ON {dimTable}({LastSeenColumn});";
    }

    /// <summary>
    /// The rendered SQL interval for <see cref="LastSeenRefreshGuardHours"/> — the ONE place
    /// <see cref="UpsertSql"/>'s four guard sites (pre-filter and conflict arm, times the compressed and
    /// text branches) get the width from, so the guard cannot drift between sites or between the two dim
    /// tables. Plural unconditionally — PostgreSQL accepts <c>interval '1 hours'</c>.
    /// </summary>
    internal static readonly string LastSeenRefreshGuardInterval =
        "INTERVAL '" + LastSeenRefreshGuardHours.ToString(CultureInfo.InvariantCulture) + " hours'";

    /// <summary>
    /// The batch insert of new content: ONE statement, two array parameters plus the collection timestamp, so it
    /// carries no multi-statement/positional-parameter hazard (an Npgsql batch mixing the two fails
    /// SILENTLY). <c>ON CONFLICT DO NOTHING</c> is what makes the write path idempotent and is the
    /// whole dedup mechanism: the second and every later sighting of the same content writes nothing here.
    ///
    /// <para><b>#9304: this statement never updates a dimension row.</b> The liveness stamp of a digest is on its narrow
    /// <see cref="PayloadDimensionSeen"/> row, and <see cref="TouchSql"/> refreshes it, so an unchanged text or plan is
    /// not rewritten (and a text's trigrams are not added to the GIN index again). The <c>WHERE NOT EXISTS</c> pre-filter
    /// reads the stamp table: a digest whose stamp is inside the <see cref="LastSeenRefreshGuardHours"/> window never
    /// reaches the insert, so the conflict arm runs at most once per guard window for a digest.</para>
    ///
    /// <para><b>The conflict arm LOCKS the conflicting row, on purpose.</b> It is <c>DO UPDATE ... WHERE</c>, whose
    /// <c>WHERE</c> is true only when the dimension row's own <c>last_seen</c> is more than
    /// <see cref="PayloadDimensionSeen.WideRowRefreshHours"/> behind, and every GC candidate is. Taking the row lock is what
    /// keeps a digest this batch is about to reference from being retired under it: a GC batch that reaches the row later
    /// waits for this transaction, re-reads the row's new <c>last_seen</c> and skips it. With <c>DO NOTHING</c>, which takes
    /// no lock, this order loses the content: the wide row is live (nothing happens), the GC locks it, <see cref="TouchSql"/>
    /// skips it (<c>SKIP LOCKED</c>) and stamps the stamp row, the writer commits its fact rows, and the GC
    /// deletes the stamp with the row, leaving the fact rows with no content. The wide row is locked before the stamp row, the same order
    /// as the GC (wide row in its <c>gone</c>, stamp in its <c>unstamped</c>), so this adds no deadlock. The #4249 cost of the old
    /// arm, a lock on every conflicting row, stays small: the pre-filter keeps a fresh digest from reaching the arm. A new
    /// dimension row's stamp row is written by the insert trigger (<see cref="PayloadDimensionSeen.TriggerSql"/>), at the
    /// same collection timestamp.</para>
    ///
    /// <para>Callers MUST pass digest-deduplicated arrays, and in digest ORDER: dedup makes a batch conflict-free with
    /// itself, the order makes it conflict-free with its siblings (two sessions that insert two shared digests in
    /// opposite order wait on each other, 40P01, #1801). <c>PayloadDimensionBatch.ToArrays</c> imposes both, and the
    /// <c>ORDER BY u.digest</c> keeps the order the filtered plan inserts in, whatever join the planner picks for the
    /// pre-filter (#4249).</para>
    ///
    /// <para>#2069: the compressed-content dim inserts gzip BYTES into <see cref="CompressedContentColumn"/> (text column
    /// left NULL on new rows); every other dim keeps the text shape. #2171: <paramref name="compressContent"/> false routes
    /// the plan dim through the TEXT branch instead (<c>plan_xml_compression = 'none'</c>).</para>
    /// </summary>
    public static string UpsertSql(string dimTable, bool compressContent = true)
    {
        if (string.Equals(dimTable, QueryPlanDimTable, StringComparison.Ordinal))
        {
            return RoutedPlanUpsertSql(compressContent);
        }

        var seen = PayloadDimensionSeen.SeenName(dimTable);
        var freshStamp =
            $"WHERE NOT EXISTS (\n" +
            $"    SELECT 1 FROM {seen} s\n" +
            $"    WHERE s.{DigestColumn} = u.digest\n" +
            $"    AND   s.{LastSeenColumn} >= $3 - {LastSeenRefreshGuardInterval})\n" +
            $"ORDER BY u.digest\n" +
            $"ON CONFLICT ({DigestColumn}) DO UPDATE SET {LastSeenColumn} = EXCLUDED.{LastSeenColumn}\n" +
            $"WHERE {dimTable}.{LastSeenColumn} < EXCLUDED.{LastSeenColumn} - {PayloadDimensionSeen.WideRowRefreshInterval}";

        if (compressContent && string.Equals(dimTable, CompressedContentDimTable, StringComparison.Ordinal))
        {
            return
                $"INSERT INTO {dimTable} ({DigestColumn}, {CompressedContentColumn}, {LastSeenColumn})\n" +
                $"SELECT u.digest, u.payload, $3\n" +
                $"FROM unnest($1::bytea[], $2::bytea[]) AS u(digest, payload)\n" +
                freshStamp;
        }

        var payloadColumn = PayloadColumnOf(dimTable);
        return
            $"INSERT INTO {dimTable} ({DigestColumn}, {payloadColumn}, {LastSeenColumn})\n" +
            $"SELECT u.digest, u.payload, $3\n" +
            $"FROM unnest($1::bytea[], $2::text[]) AS u(digest, payload)\n" +
            freshStamp;
    }

    /// <summary>
    /// The plan dimension's batch insert (#11516): ONE statement of two steps. <c>stamped</c> writes the stamp
    /// (<c>collect.query_plan_dim_seen</c>) of every digest that has no stamp fresher than <see cref="LastSeenRefreshGuardHours"/>,
    /// with <c>ON CONFLICT DO NOTHING RETURNING digest</c>, so only the digests whose stamp this statement wrote come back. The
    /// content insert into <c>collect.plan_content</c> takes exactly those digests, so a digest that already has a stamp (routed or
    /// not, fresh or stale) writes no content, and the stamp and its content commit or roll back together.
    ///
    /// <para><c>day</c> and <c>content_day</c> are the UTC date of <c>$3</c>, the collection timestamp the writer passes (a
    /// <c>timestamp without time zone</c> that holds UTC, the stamp's own <c>last_seen</c>), never the store's clock or session time zone.
    /// A day with no partition lands in the DEFAULT partition, and the stamp still names that day. The text branch
    /// (<paramref name="compressContent"/> false, <c>plan_xml_compression = 'none'</c>) writes <c>query_plan_xml</c> and leaves the gzip column NULL.</para>
    ///
    /// <para><c>collect.plan_content</c> holds one row per (digest, day). A digest whose stamp the routed GC deleted can arrive again on the
    /// day its content was copied forward to, so the content insert is <c>ON CONFLICT (digest, day) DO NOTHING</c>: the row that is there is
    /// the same plan, and the new stamp names its day.</para>
    ///
    /// <para>The stamp insert's unique check waits for a transaction that is deleting the same stamp (the GC) and, once it commits,
    /// inserts and wins, so a re-sighting of a digest the GC is retiring writes its content again. Callers pass the digest-deduplicated,
    /// digest-ordered arrays <c>PayloadDimensionBatch.ToArrays</c> returns, as for the other dimension.</para>
    /// </summary>
    internal static string RoutedPlanUpsertSql(bool compressContent)
    {
        var seen = PayloadDimensionSeen.TableName(QueryPlanDimTable);
        var payloadType = compressContent ? "bytea" : "text";
        var contentColumn = compressContent ? CompressedContentColumn : PayloadColumnOf(QueryPlanDimTable);
        return
            $"WITH stamped AS (\n" +
            $"    INSERT INTO {seen} ({DigestColumn}, {LastSeenColumn}, {PlanContentPartitions.ContentDayColumn})\n" +
            $"    SELECT u.digest, $3, $3::date\n" +
            $"    FROM unnest($1::bytea[], $2::{payloadType}[]) AS u(digest, payload)\n" +
            $"    WHERE NOT EXISTS (\n" +
            $"        SELECT 1 FROM {seen} s\n" +
            $"        WHERE s.{DigestColumn} = u.digest\n" +
            $"        AND   s.{LastSeenColumn} >= $3 - {LastSeenRefreshGuardInterval})\n" +
            $"    ORDER BY u.digest\n" +
            $"    ON CONFLICT ({DigestColumn}) DO NOTHING\n" +
            $"    RETURNING {DigestColumn})\n" +
            $"INSERT INTO {PlanContentPartitions.ParentTable} ({DigestColumn}, {contentColumn}, day)\n" +
            $"SELECT u.digest, u.payload, $3::date\n" +
            $"FROM unnest($1::bytea[], $2::{payloadType}[]) AS u(digest, payload)\n" +
            $"JOIN stamped w ON w.{DigestColumn} = u.digest\n" +
            $"ORDER BY u.digest\n" +
            $"ON CONFLICT ({DigestColumn}, day) DO NOTHING";
    }

    /// <summary>
    /// The plan dimension's keep-alive (#11516), as <see cref="TouchSql"/> for the text dimension minus the wide row: <c>stamped</c>
    /// refreshes the stamp of every digest whose stamp is more than <see cref="LastSeenRefreshGuardHours"/> stale, routed or not, and never
    /// writes <c>content_day</c>; <c>adopted</c> stamps a digest that has no stamp and a legacy row in <c>collect.query_plan_dim</c>,
    /// with a NULL <c>content_day</c> (the row skips a legacy row a GC batch holds, <c>FOR KEY SHARE SKIP LOCKED</c>). The legacy row's own
    /// <c>last_seen</c> is not refreshed: liveness lives on the stamp.
    ///
    /// <para>The result is the digests of the array that are absent: no stamp that names a day, and no legacy row. A stamp with a
    /// <c>content_day</c> reads as present without a probe of the partition (a dangling stamp reads as present until the sweep that
    /// deletes it runs), so absent means no stamp, or a NULL-routed stamp whose legacy row is gone.</para>
    ///
    /// <para><b>A stale stamp the refresh skipped is absent too, routed or legacy (#11570).</b> Both GCs row-lock the stale stamps they are
    /// about to delete: the legacy GC's <see cref="CursoredDeleteSql"/> for NULL-routed stamps and the routed GC's
    /// <see cref="RoutedStampDeleteSql"/> for stamps that name a day. <c>stamped</c> skips a locked stamp. Without this the touch would read
    /// the digest as present (a stamp that names a day, or a legacy row its snapshot still sees) and the GC would then delete the stamp, leaving
    /// the fact with no plan once that day's partition drops. Any stale stamp that <c>stamped</c> did not update is therefore returned as
    /// absent, and the collector fetches the plan again: its stamp insert waits for the GC's delete, and once that commits it inserts the
    /// stamp and the content. Other statements row-lock a stale stamp without deleting it: a concurrent touch refreshing it, the Query Store
    /// map's <c>dim_touch</c> (<c>QueryStorePlanMap.TouchAndProbeSql</c>), and a legacy GC batch that locks a stamp and then keeps it (its legacy row
    /// is fresher) or rolls back. Each of those costs one extra plan fetch at most: the re-fetch writes no content for a digest that has a
    /// stamp, and the next touch refreshes it.</para>
    /// </summary>
    internal static string RoutedPlanTouchSql()
    {
        var seen = PayloadDimensionSeen.TableName(QueryPlanDimTable);
        return
            $"WITH stamped AS (\n" +
            $"    UPDATE {seen} SET {LastSeenColumn} = $2\n" +
            $"    WHERE {DigestColumn} IN (\n" +
            $"        SELECT s.{DigestColumn} FROM {seen} s\n" +
            $"        WHERE s.{DigestColumn} = ANY($1::bytea[])\n" +
            $"        AND   s.{LastSeenColumn} < $2 - {LastSeenRefreshGuardInterval}\n" +
            $"        ORDER BY s.{DigestColumn}\n" +
            $"        FOR UPDATE SKIP LOCKED)\n" +
            $"    RETURNING {DigestColumn}),\n" +
            $"adopted AS (\n" +
            $"    INSERT INTO {seen} ({DigestColumn}, {LastSeenColumn})\n" +
            $"    SELECT m.{DigestColumn}, $2\n" +
            $"    FROM (SELECT w.{DigestColumn} FROM unnest($1::bytea[]) AS w({DigestColumn})\n" +
            $"          WHERE NOT EXISTS (SELECT 1 FROM {seen} s WHERE s.{DigestColumn} = w.{DigestColumn})\n" +
            $"          OFFSET 0) AS m\n" +
            $"    WHERE EXISTS (SELECT 1 FROM collect.{QueryPlanDimTable} d WHERE d.{DigestColumn} = m.{DigestColumn} FOR KEY SHARE SKIP LOCKED)\n" +
            $"    ORDER BY m.{DigestColumn}\n" +
            $"    ON CONFLICT ({DigestColumn}) DO NOTHING\n" +
            $"    RETURNING 1)\n" +
            $"SELECT w.digest FROM unnest($1::bytea[]) AS w(digest)\n" +
            $"WHERE (NOT EXISTS (SELECT 1 FROM {seen} s WHERE s.{DigestColumn} = w.digest AND s.{PlanContentPartitions.ContentDayColumn} IS NOT NULL)\n" +
            $"       AND   NOT EXISTS (SELECT 1 FROM collect.{QueryPlanDimTable} d WHERE d.{DigestColumn} = w.digest))\n" +
            $"OR    EXISTS (SELECT 1 FROM {seen} s\n" +
            $"              WHERE s.{DigestColumn} = w.digest\n" +
            $"              AND   s.{LastSeenColumn} < $2 - {LastSeenRefreshGuardInterval}\n" +
            $"              AND   NOT EXISTS (SELECT 1 FROM stamped t WHERE t.{DigestColumn} = w.digest))\n" +
            $"ORDER BY w.digest";
    }

    /// <summary>
    /// The routed stamp GC's batch (#11516): deletes up to <paramref name="cap"/> stamps that name a <c>content_day</c> and are behind the
    /// cutoff (<c>$1</c>), oldest first by the stamp's <c>last_seen</c> index, and returns the deleted stamps' <c>last_seen</c> values so the
    /// caller takes their maximum as the next batch's cursor (<paramref name="hasCursor"/> adds <c>AND last_seen &gt;= $2</c>). A stamp
    /// with a NULL <c>content_day</c> is the legacy GC's (<see cref="CursoredDeleteSql"/>) and is never read here. Content rows are not
    /// deleted: they leave with their day's partition. The delete is by heap position and re-checks <c>last_seen</c> and
    /// <c>content_day</c>, so a stamp a writer refreshed meanwhile (a new position) is left alone.
    /// </summary>
    internal static string RoutedStampDeleteSql(int cap, bool hasCursor)
    {
        var seen = PayloadDimensionSeen.TableName(QueryPlanDimTable);
        var capText = cap.ToString(CultureInfo.InvariantCulture);
        return
            $"WITH due AS MATERIALIZED (\n" +
            $"    SELECT s.ctid AS seen_ctid FROM {seen} s\n" +
            $"    WHERE s.{PlanContentPartitions.ContentDayColumn} IS NOT NULL\n" +
            $"    AND   s.{LastSeenColumn} < $1\n" +
            (hasCursor ? $"    AND   s.{LastSeenColumn} >= $2\n" : string.Empty) +
            $"    ORDER BY s.{LastSeenColumn} LIMIT {capText})\n" +
            $"DELETE FROM {seen} s\n" +
            $"WHERE s.ctid = ANY (ARRAY(SELECT due.seen_ctid FROM due))\n" +
            $"AND   s.{LastSeenColumn} < $1\n" +
            $"AND   s.{PlanContentPartitions.ContentDayColumn} IS NOT NULL\n" +
            $"RETURNING s.{LastSeenColumn}";
    }

    /// <summary>
    /// The keep-alive for digests a batch referenced: ONE statement, one array of digests plus the collection timestamp. It
    /// refreshes the stamp row (<see cref="PayloadDimensionSeen"/>) of every digest whose stamp is more than
    /// <see cref="LastSeenRefreshGuardHours"/> stale, writes one for a dimension row that has none, and returns the digests
    /// of the array that have NO dimension row at all (the fact row written from them resolves to nothing, and the caller
    /// must stop presenting them). The writer runs it for the digests it inserted or found as well as the ones a batch
    /// referenced without content, so every digest a batch references is stamped.
    ///
    /// <para>The GC liveness invariant holds as it did on the dimension row: a digest a batch references is stamped, never
    /// left older than <see cref="LastSeenRefreshGuardHours"/> behind the newest fact row pointing at it, so the sweep (which
    /// trails by more than that guard) cannot delete content a live row still references. The same guard keeps the same
    /// cost cap: a continuously referenced digest takes at most <c>24 / LastSeenRefreshGuardHours</c> stamp updates a day.</para>
    ///
    /// <para><b>The dimension row's own <c>last_seen</c></b> is refreshed here too, when it is more than
    /// <see cref="PayloadDimensionSeen.WideRowRefreshHours"/> stale, for the sake of an older build that prunes on it (see
    /// <see cref="PayloadDimensionSeen"/>). No other path updates a dimension row.</para>
    ///
    /// <para>The rows to refresh are chosen and locked in a subquery (<c>FOR UPDATE SKIP LOCKED</c>), so the refresh never
    /// waits on a row lock, for the reason the old shape gave: there is no single lock order across this statement, the
    /// insert (<see cref="UpsertSql"/>), the Query Store plan map's <c>dim_touch</c> and the GC's stamp delete, and a waiting
    /// refresh would turn that into a deadlock that rolls back a whole batch. Skipping a locked row is safe because whoever
    /// holds a stale-but-live stamp is refreshing it, or a transaction that rolls back leaves it stale for the next cycle,
    /// far inside the GC's margin. The
    /// adopt step tests the row with <c>FOR KEY SHARE SKIP LOCKED</c> and leaves one a GC batch holds: a stamp written for a row that
    /// batch then deletes would outlive it (#10025), and on a store that holds the stamp table's foreign key again the stamp insert
    /// would wait on that row through the key and deadlock (#9304). The GC adopts the stamp of a row it kept on its next pass. The stamp test sits behind <c>OFFSET 0</c>, so the planner cannot push the locking test below it and lock the wide row of every wanted digest: only a digest with no stamp row is locked (#9304). The GC cannot be the holder of a row a live digest owns: it only reaches stamps older
    /// than the dimension cutoff of <c>DarlingRetention.ComputeDimensionCutoff</c>, at least the guard plus one day behind. A skipped row
    /// correctly counts as present. A stamp row that does not exist yet is inserted with <c>DO NOTHING</c>, which takes no
    /// lock either.</para>
    ///
    /// <para>The absent-digest read is a plain read of the table as the statement began, and a digest another, uncommitted
    /// batch is still inserting is reported absent. That costs one extra render on the next cycle and nothing else.</para>
    /// </summary>
    public static string TouchSql(string dimTable)
    {
        PayloadColumnOf(dimTable);
        if (string.Equals(dimTable, QueryPlanDimTable, StringComparison.Ordinal))
        {
            return RoutedPlanTouchSql();
        }

        var seen = PayloadDimensionSeen.SeenName(dimTable);
        return
            $"WITH want AS (\n" +
            $"    SELECT d.{DigestColumn} FROM {dimTable} d\n" +
            $"    WHERE d.{DigestColumn} = ANY($1::bytea[])\n" +
            $"    AND   NOT EXISTS (\n" +
            $"        SELECT 1 FROM {seen} s\n" +
            $"        WHERE s.{DigestColumn} = d.{DigestColumn}\n" +
            $"        AND   s.{LastSeenColumn} >= $2 - {LastSeenRefreshGuardInterval})),\n" +
            $"stamped AS (\n" +
            $"    UPDATE {seen} SET {LastSeenColumn} = $2\n" +
            $"    WHERE {DigestColumn} IN (\n" +
            $"        SELECT s.{DigestColumn} FROM {seen} s\n" +
            $"        WHERE s.{DigestColumn} IN (SELECT {DigestColumn} FROM want)\n" +
            $"        AND   s.{LastSeenColumn} < $2 - {LastSeenRefreshGuardInterval}\n" +
            $"        ORDER BY s.{DigestColumn}\n" +
            $"        FOR UPDATE SKIP LOCKED)\n" +
            $"    RETURNING 1),\n" +
            $"adopted AS (\n" +
            $"    INSERT INTO {seen} ({DigestColumn}, {LastSeenColumn})\n" +
            $"    SELECT m.{DigestColumn}, $2\n" +
            $"    FROM (SELECT w.{DigestColumn} FROM want w\n" +
            $"          WHERE NOT EXISTS (SELECT 1 FROM {seen} s WHERE s.{DigestColumn} = w.{DigestColumn})\n" +
            $"          OFFSET 0) AS m\n" +
            $"    WHERE EXISTS (SELECT 1 FROM {dimTable} d WHERE d.{DigestColumn} = m.{DigestColumn} FOR KEY SHARE SKIP LOCKED)\n" +
            $"    ORDER BY m.{DigestColumn}\n" +
            $"    ON CONFLICT ({DigestColumn}) DO NOTHING\n" +
            $"    RETURNING 1),\n" +
            $"widened AS (\n" +
            $"    UPDATE {dimTable} SET {LastSeenColumn} = $2\n" +
            $"    WHERE {DigestColumn} IN (\n" +
            $"        SELECT d.{DigestColumn} FROM {dimTable} d\n" +
            $"        WHERE d.{DigestColumn} IN (SELECT {DigestColumn} FROM want)\n" +
            $"        AND   d.{LastSeenColumn} < $2 - {PayloadDimensionSeen.WideRowRefreshInterval}\n" +
            $"        ORDER BY d.{DigestColumn}\n" +
            $"        FOR UPDATE SKIP LOCKED)\n" +
            $"    RETURNING 1)\n" +
            $"SELECT w.digest FROM unnest($1::bytea[]) AS w(digest)\n" +
            $"WHERE NOT EXISTS (SELECT 1 FROM {dimTable} d WHERE d.{DigestColumn} = w.digest)\n" +
            $"ORDER BY w.digest";
    }

    /// <summary>
    /// The dimension GC's batch (#9304): deletes up to <paramref name="cap"/> stamps (<see cref="PayloadDimensionSeen"/>)
    /// behind the cutoff (<c>$1</c>), oldest first, each with its dimension row, and returns the stamp values it deleted, so
    /// the caller takes their maximum as the next batch's cursor (<paramref name="hasCursor"/> adds
    /// <c>AND last_seen &gt;= $2</c>, the keyset cursor of <c>DarlingRetention.CursoredRowCappedDeleteSql</c>). The one
    /// statement deletes the dimension rows and their stamps, so a batch that times out rolls back both.
    ///
    /// <para><b>Which rows.</b> The batch is the first <paramref name="cap"/> stamps behind the cutoff, in stamp order, whose
    /// dimension row's own <c>last_seen</c> is behind the cutoff too, or that have no dimension row at all. A stamp that is
    /// stale while its dimension row is fresh (a store back from an older build, which stamped the dimension row only) takes no
    /// place under the cap: <c>more</c> reads on past the first <paramref name="cap"/> stamps for as many as such stamps left
    /// out.</para>
    ///
    /// <para><b>How it finds the dimension rows (#10025).</b> The stamp index gives the due digests in a few milliseconds. A
    /// primary key probe of the dimension per digest is one random leaf read of an index that does not stay in memory on a
    /// large store, and those reads were most of each batch's time. Rows that age out together were mostly written together,
    /// so they sit on a short run of heap pages. The batch probes every <see cref="GcPageSampleEvery"/>th due digest and the
    /// last one by key, takes the 5th to 95th percentile of their heap pages as a window, and reads the window's pages in order
    /// with a TID range scan, keeping the rows whose digest is due. The <c>OFFSET 0</c> keeps the window a page read, so the
    /// planner cannot turn it back into a key probe per due digest. A due digest outside the window gets the primary key probe. A window wider
    /// than a quarter of <paramref name="cap"/> pages is not read, and every digest gets the probe. The window decides only how
    /// a row is found, never whether it is deleted, so the rows a batch deletes are the rows the probe alone finds.</para>
    ///
    /// <para>The dimension row's own <c>last_seen</c> is tested twice, as <c>QueryStoreTextSeen.PruneSql</c> tests the text
    /// row's: when the row is found, so a fresh row takes no place under the cap, and on the <c>DELETE</c> itself, which is
    /// what a concurrent refresh is re-checked against. Every stamp behind the cutoff is also behind
    /// <see cref="PayloadDimensionSeen.WideRowRefreshHours"/>, so a refresh that references the digest rewrites the dimension
    /// row first (<see cref="TouchSql"/>), and the delete, which waited for that row, reads the new version and skips it.</para>
    ///
    /// <para><b>How the stamps go (#10025).</b> No foreign key ties a stamp to its dimension row
    /// (<see cref="PayloadDimensionSeenForeignKeyDrop"/>): a key runs one lookup of the stamp table's primary key per deleted
    /// dimension row, a random leaf read each on a large store. <c>stale</c> and <c>more</c> carry each stamp's heap position
    /// instead, and <c>unstamped</c> deletes, by position, the stamps of exactly the digests <c>gone</c> returns, re-checking
    /// each stamp's <c>last_seen</c> against the cutoff. Concurrency stays on the dimension row: a refresh that keeps a
    /// digest rewrites its dimension row, the <c>DELETE</c> of <c>gone</c> skips that row, and a stamp whose row was not
    /// deleted is never touched. A stamp refreshed meanwhile has a new position and a <c>last_seen</c> past the cutoff, so the
    /// delete by position skips it. When that stamp's dimension row was deleted all the same (the refresh skipped a row this
    /// batch held), <c>moved</c> deletes it by key, so no fresh stamp outlives its row and holds back the next insert of that
    /// content (<see cref="UpsertSql"/>'s pre-filter reads the stamp). <c>moved</c> runs no key lookup when <c>unstamped</c>
    /// deleted as many stamps as <c>gone</c> deleted rows, which is every batch that met no such refresh. The dimension row is
    /// locked before its stamp, the order of <see cref="UpsertSql"/>.</para>
    ///
    /// <para><b>The plan dimension's stamps are locked where they are read (#11516).</b> A keep-alive of a legacy plan refreshes the
    /// stamp only (<see cref="RoutedPlanTouchSql"/>), never the legacy row's <c>last_seen</c>, so the <c>DELETE</c> of <c>gone</c> cannot
    /// tell that the plan was seen again. For that dimension <c>stale</c> and <c>more</c> read the stamps <c>FOR UPDATE SKIP LOCKED</c>.
    /// A stamp under an uncommitted refresh is skipped: it is not judged, so neither it nor its legacy row is deleted, and the batch
    /// reads on to the next stamp, so a skipped stamp does not shorten it. A refresh that committed after the statement's snapshot
    /// is read by the lock as the stamp's newest version, which fails the <c>last_seen</c> test and drops the stamp from the batch. A
    /// stamp the batch holds cannot move before <c>unstamped</c> deletes it, so <c>moved</c> finds nothing to delete by key on
    /// this dimension. The refresh never waits on the lock (<c>SKIP LOCKED</c> in <see cref="RoutedPlanTouchSql"/>), so no
    /// wait is added. A skipped stamp that sits behind the batch's cursor is read again by the next pass.</para>
    ///
    /// <para><b>No join between the deletes' outputs.</b> The planner estimates a few rows for every <c>DELETE</c> of a
    /// position list, whatever the list holds, so a join of two of them plans as a nested loop that reads one output once per
    /// row of the other: a batch of 25,000 rows compares the two 625 million times. So no step joins two deletes' outputs.
    /// <c>moved</c> compares counts and groups the two outputs' digests (a digest <c>gone</c> returned and <c>unstamped</c> did
    /// not is the only one that appears once, because <c>unstamped</c> deletes only stamps of digests <c>gone</c> returned and
    /// a digest appears at most once in each), and the result reads <c>lone</c> on its own. The one join that takes a
    /// delete's output, <c>gone</c>'s to <c>due</c>, has on its other side <c>due</c>, estimated from the stamp index.</para>
    ///
    /// <para><b>Stamps with no dimension row.</b> A delete of a dimension row that is not this statement's leaves the stamp
    /// (an operator's, an older build's after a rollback). <c>orphan</c> is the stamps of <c>stale</c> with no dimension row at
    /// all, and <c>more</c> takes one it reads past as it takes a due row. <c>lone</c> deletes them by position, re-checking
    /// each one's <c>last_seen</c> against the cutoff. They have no dimension row, so none is a digest <c>gone</c> returns, and
    /// the stamps <c>lone</c> deletes are never the ones <c>unstamped</c> deletes. Such a stamp takes a place under the cap and
    /// is returned like the stamp of a deleted row. So a run of them at the bottom of the
    /// stamp index costs a batch no more than its cap, the cursor moves past them, and the drain goes on to the due rows behind
    /// them. A batch that read past them without counting them would look every one of them up again on each pass, and a long
    /// run would outlast the statement timeout. The caller's row count of a pass includes them. Only a stamp of
    /// <c>stale</c> that found no due row is looked up a second time.</para>
    /// </summary>
    public static string CursoredDeleteSql(string dimTable, int cap, bool hasCursor)
    {
        var seen = PayloadDimensionSeen.TableName(dimTable);
        var capText = cap.ToString(CultureInfo.InvariantCulture);
        var windowPages = Math.Max(1, cap / 4).ToString(CultureInfo.InvariantCulture);
        var sampleEvery = GcPageSampleEvery.ToString(CultureInfo.InvariantCulture);
        /* The plan dimension's stamps that name a content_day are the routed stamp GC's (RoutedStampDeleteSql): this statement reads
           only the stamps whose content is in the legacy table (a NULL content_day). */
        var isPlanDim = string.Equals(dimTable, QueryPlanDimTable, StringComparison.Ordinal);
        var legacyOnly = isPlanDim
            ? $"    AND   s.{PlanContentPartitions.ContentDayColumn} IS NULL\n"
            : string.Empty;
        /* A refresh of a legacy plan's stamp leaves the legacy row's own last_seen alone (RoutedPlanTouchSql), so the delete of the row
           cannot see it. The stamps the batch judges are row-locked where they are read: a stamp under an uncommitted refresh is skipped,
           and a refresh that committed after the statement's snapshot is read as its newest version, which fails the last_seen test. */
        var lockStamps = isPlanDim ? " FOR UPDATE OF s SKIP LOCKED" : string.Empty;
        return
            $"WITH stale AS MATERIALIZED (\n" +
            $"    SELECT s.{DigestColumn}, s.{LastSeenColumn}, s.ctid AS seen_ctid FROM {seen} s\n" +
            $"    WHERE s.{LastSeenColumn} < $1\n" +
            legacyOnly +
            (hasCursor ? $"    AND   s.{LastSeenColumn} >= $2\n" : string.Empty) +
            $"    ORDER BY s.{LastSeenColumn} LIMIT {capText}{lockStamps}),\n" +
            $"sample AS MATERIALIZED (\n" +
            $"    SELECT (k.ctid::text::point)[0]::bigint AS page\n" +
            $"    FROM (SELECT f.{DigestColumn}, row_number() OVER (ORDER BY f.{LastSeenColumn}) AS rn FROM stale f) AS u\n" +
            $"    JOIN collect.{dimTable} k ON k.{DigestColumn} = u.{DigestColumn}\n" +
            $"    WHERE u.rn % {sampleEvery} = 1 OR u.rn = (SELECT count(*) FROM stale)),\n" +
            $"win AS MATERIALIZED (\n" +
            $"    SELECT w.lo, w.hi FROM (\n" +
            $"        SELECT percentile_disc(0.05) WITHIN GROUP (ORDER BY page) AS lo,\n" +
            $"               percentile_disc(0.95) WITHIN GROUP (ORDER BY page) AS hi\n" +
            $"        FROM sample) AS w\n" +
            $"    WHERE w.hi - w.lo < {windowPages}),\n" +
            $"near AS MATERIALIZED (\n" +
            $"    SELECT r.{DigestColumn}, r.row_ctid FROM (\n" +
            $"        SELECT d.{DigestColumn}, d.ctid AS row_ctid, d.{LastSeenColumn} FROM collect.{dimTable} d\n" +
            $"        WHERE d.ctid >= (SELECT format('(%s,0)', w.lo)::tid FROM win w)\n" +
            $"        AND   d.ctid <  (SELECT format('(%s,0)', w.hi + 1)::tid FROM win w)\n" +
            $"        OFFSET 0) AS r\n" +
            $"    WHERE r.{LastSeenColumn} < $1\n" +
            $"    AND   r.{DigestColumn} IN (SELECT f.{DigestColumn} FROM stale f)),\n" +
            $"judged AS MATERIALIZED (\n" +
            $"    SELECT f.{DigestColumn}, f.{LastSeenColumn}, f.seen_ctid,\n" +
            $"           COALESCE(n.row_ctid, (SELECT k.ctid FROM collect.{dimTable} k\n" +
            $"                                 WHERE k.{DigestColumn} = f.{DigestColumn} AND k.{LastSeenColumn} < $1)) AS row_ctid\n" +
            $"    FROM stale f LEFT JOIN near n ON n.{DigestColumn} = f.{DigestColumn}),\n" +
            $"orphan AS MATERIALIZED (\n" +
            $"    SELECT j.seen_ctid FROM judged j\n" +
            $"    WHERE j.row_ctid IS NULL\n" +
            $"    AND   (SELECT k.ctid FROM collect.{dimTable} k WHERE k.{DigestColumn} = j.{DigestColumn}) IS NULL),\n" +
            $"more AS MATERIALIZED (\n" +
            $"    SELECT s.{DigestColumn}, s.{LastSeenColumn}, s.ctid AS seen_ctid, x.row_ctid FROM {seen} s\n" +
            $"    LEFT JOIN LATERAL (\n" +
            $"        SELECT k.ctid AS row_ctid, k.{LastSeenColumn} < $1 AS is_due FROM collect.{dimTable} k\n" +
            $"        WHERE k.{DigestColumn} = s.{DigestColumn}\n" +
            $"        OFFSET 0) AS x ON true\n" +
            $"    WHERE s.{LastSeenColumn} < $1\n" +
            legacyOnly +
            $"    AND   s.{LastSeenColumn} >= (SELECT max(f.{LastSeenColumn}) FROM stale f)\n" +
            $"    AND   NOT EXISTS (SELECT 1 FROM stale f WHERE f.{DigestColumn} = s.{DigestColumn})\n" +
            $"    AND   x.is_due IS NOT FALSE\n" +
            $"    ORDER BY s.{LastSeenColumn}\n" +
            $"    LIMIT (SELECT {capText} - count(*) FROM judged j WHERE j.row_ctid IS NOT NULL) - (SELECT count(*) FROM orphan){lockStamps}),\n" +
            $"due AS MATERIALIZED (\n" +
            $"    SELECT j.{DigestColumn}, j.{LastSeenColumn}, j.row_ctid, j.seen_ctid FROM judged j WHERE j.row_ctid IS NOT NULL\n" +
            $"    UNION ALL\n" +
            $"    SELECT m.{DigestColumn}, m.{LastSeenColumn}, m.row_ctid, m.seen_ctid FROM more m WHERE m.row_ctid IS NOT NULL),\n" +
            $"gone AS (\n" +
            $"    DELETE FROM collect.{dimTable} d\n" +
            $"    WHERE d.ctid = ANY (ARRAY(SELECT due.row_ctid FROM due))\n" +
            $"    AND   d.{LastSeenColumn} < $1\n" +
            $"    RETURNING d.{DigestColumn}),\n" +
            $"unstamped AS (\n" +
            $"    DELETE FROM {seen} s\n" +
            $"    WHERE s.ctid = ANY (ARRAY(SELECT due.seen_ctid FROM gone JOIN due ON due.{DigestColumn} = gone.{DigestColumn}))\n" +
            $"    AND   s.{LastSeenColumn} < $1\n" +
            $"    RETURNING s.{DigestColumn}),\n" +
            $"lone AS (\n" +
            $"    DELETE FROM {seen} s\n" +
            $"    WHERE s.ctid = ANY (ARRAY(\n" +
            $"        SELECT o.seen_ctid FROM orphan o\n" +
            $"        UNION ALL\n" +
            $"        SELECT m.seen_ctid FROM more m WHERE m.row_ctid IS NULL))\n" +
            $"    AND   s.{LastSeenColumn} < $1\n" +
            $"    RETURNING s.{LastSeenColumn}),\n" +
            $"moved AS (\n" +
            $"    DELETE FROM {seen} s\n" +
            $"    WHERE (SELECT count(*) FROM unstamped) < (SELECT count(*) FROM gone)\n" +
            legacyOnly +
            $"    AND   s.{DigestColumn} = ANY (ARRAY(\n" +
            $"        SELECT x.{DigestColumn} FROM (\n" +
            $"            SELECT g.{DigestColumn} FROM gone g\n" +
            $"            UNION ALL\n" +
            $"            SELECT u.{DigestColumn} FROM unstamped u) AS x\n" +
            $"        GROUP BY x.{DigestColumn} HAVING count(*) = 1))\n" +
            $"    RETURNING 1)\n" +
            $"SELECT due.{LastSeenColumn} FROM gone JOIN due ON due.{DigestColumn} = gone.{DigestColumn}\n" +
            $"UNION ALL\n" +
            $"SELECT l.{LastSeenColumn} FROM lone l";
    }

    /// <summary>
    /// How sparsely the dimension GC samples a batch's due digests for its heap window (<see cref="CursoredDeleteSql"/>):
    /// one primary key probe per this many due digests. A batch at the 50,000-row ceiling probes 250.
    /// </summary>
    public const int GcPageSampleEvery = 200;
}
