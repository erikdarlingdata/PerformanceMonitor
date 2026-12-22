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
/// Hash-keyed dimension tables that store query and procedure text and plan payloads once (#1767).
///
/// <para>The key is a content digest, not a SQL Server hash: <c>query_plan_hash</c> is shape-only, <c>query_hash</c>
/// collapses literals, and <c>plan_handle</c> needs offsets.</para>
///
/// <para>Inline columns stay, NULL on new rows (#1759). Readers coalesce them with the dim join.</para>
/// </summary>
public static class PayloadDimensions
{
    /// <summary>One diverted payload column: where it lives, and where its content goes instead.</summary>
    /// <param name="TargetTable">The fact table whose collector emits this column.</param>
    /// <param name="PayloadColumn">Inline column name (kept, written NULL on new rows).</param>
    /// <param name="DimTable">The dimension table storing the content once, keyed by digest.</param>
    /// <param name="DigestColumn">The fact column whose digest resolves back to <paramref name="DimTable"/>.</param>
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
    /// How stale <see cref="LastSeenColumn"/> may get before a re-sighting refreshes it. It is indexed, so each touch
    /// is non-HOT and costly in WAL (#4503). Must not exceed the trailing margin of
    /// <see cref="DarlingRetention.ComputeDimensionCutoff"/>.
    /// </summary>
    public const int LastSeenRefreshGuardHours = 6;

    /// <summary>
    /// GC watermark: the newest collection that referenced this content. Past fact retention, nothing references it,
    /// so the sweep is an indexed range scan instead of an anti-join.
    /// </summary>
    public const string LastSeenColumn = "last_seen";

    /// <summary>
    /// Every diverted payload column. <c>procedure_stats</c> has no <c>query_text</c> column, so it has no text entry. Both fact tables
    /// share one plan dimension, so identical plan XML stores once fleet-wide.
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
    /// Per fact table, "this row carries a payload digest". The #1795 GC bound probe and the V39 partial indexes use
    /// exactly this text so the probe stays an index-edge read. A test holds the V39 DDL to it.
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
    /// Maps a payload column index to its dimension for the binary-COPY write path. Throws when a declared column is
    /// absent, since a silent miss would send payloads back inline.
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
    /// The content digest: SHA-256 over the UTF-8 bytes of the payload as stored inline, after <c>PgCollectorRowWriter.StripEmbeddedNuls</c>.
    /// Callers must strip before hashing.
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
    /// The dimension table whose content is stored gzip-compressed (#2069): plan XML compresses 14.0x under gzip against 8.9x for
    /// lz4-TOAST. Query text stays uncompressed. The digest is always over the uncompressed text, so identity is stable across the format.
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
    /// The one resolution rule every plan reader applies: inline text when the row carries it (pre-V54), else the gzip bytes
    /// decompressed, else null. A row never carries both.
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
    /// Routed read of plan content (#11516): the stamp (<c>collect.query_plan_dim_seen</c>) says whether to probe one
    /// <c>collect.plan_content</c> partition by <c>content_day</c> or <c>collect.query_plan_dim</c> (NULL day or no
    /// stamp). Missing content reads NULL. <c>OFFSET 0</c> keeps a nested loop that stops at the first row.
    ///
    /// <para>Yields <paramref name="contentAlias"/>, resolved by <see cref="ResolveContent"/>.
    /// <paramref name="stampAlias"/> must not be <c>pc</c>, <c>d</c> or <c>x</c>. The text starts with a newline and
    /// has no trailing one.</para>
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
    /// The routed plan read as plain left joins (#11516), for views whose readers mostly select no plan column: each
    /// side is unique on its join columns, so the planner drops unused joins. <c>COALESCE(routed.col, legacy.col)</c>
    /// matches <see cref="RoutedPlanContentLateral"/>. The text starts with a newline and has no trailing one.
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
    /// Existence probe (#11516) like <see cref="RoutedPlanContentLateral"/>:
    /// <c>{contentAlias}.present IS NOT NULL</c>. A stamp with a <c>content_day</c> reads present without a partition
    /// probe, so a dangling one does until swept.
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
    /// The CREATE TABLE for one dimension table. Plain tables, not hypertables: a hypertable's unique constraint must include the
    /// partitioning column, which a content-keyed dim cannot satisfy. Plain engine objects belong in a versioned migration.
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
    /// The rendered SQL interval for <see cref="LastSeenRefreshGuardHours"/>, the one place <see cref="UpsertSql"/>'s four guard sites get
    /// the width from. Plural unconditionally: PostgreSQL accepts <c>interval '1 hours'</c>.
    /// </summary>
    internal static readonly string LastSeenRefreshGuardInterval =
        "INTERVAL '" + LastSeenRefreshGuardHours.ToString(CultureInfo.InvariantCulture) + " hours'";

    /// <summary>
    /// Batch insert of new content, one statement (an Npgsql batch of multi-statement and positional parameters fails
    /// silently).
    ///
    /// <para>#9304: never updates the wide row for liveness. The stamp is on <see cref="PayloadDimensionSeen"/>,
    /// refreshed by <see cref="TouchSql"/>.</para>
    ///
    /// <para>The conflict arm locks the row on purpose, so a later GC batch re-reads <c>last_seen</c> and skips it.
    /// With <c>DO NOTHING</c> the GC could delete a referenced row. Wide row before stamp, the GC's order
    /// (#4249).</para>
    ///
    /// <para>Callers pass digest-deduplicated arrays in digest order, or concurrent batches deadlock (40P01, #1801).
    /// <c>ORDER BY u.digest</c> keeps it under any join plan (#4249).</para>
    ///
    /// <para>#2069: compressed dims store gzip bytes. #2171: <paramref name="compressContent"/> false stores
    /// text.</para>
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
    /// Plan insert (#11516): <c>stamped</c> writes a stamp for each stale or unstamped digest, and only those insert
    /// content, so stamp and content commit together.
    ///
    /// <para><c>content_day</c> is the UTC date of <c>$3</c>, never the store's clock. A missing partition falls to
    /// DEFAULT.</para>
    ///
    /// <para><c>ON CONFLICT (digest, day) DO NOTHING</c> because a GC'd digest can arrive again on a day already
    /// holding it. The stamp insert waits for a concurrent GC delete, then wins, so the content is written
    /// again.</para>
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
    /// Plan keep-alive (#11516): <c>stamped</c> refreshes stale stamps and never writes <c>content_day</c>.
    /// <c>adopted</c> stamps an unstamped legacy row, skipping one a GC batch holds. Returns the absent digests.
    ///
    /// <para>A stale stamp the refresh skipped as locked counts as absent too (#11570): the GC
    /// (<see cref="CursoredDeleteSql"/>, <see cref="RoutedStampDeleteSql"/>) is deleting it, and calling it present
    /// would leave the fact with no plan. Other locks cost at most one extra fetch.</para>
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
    /// Routed stamp GC batch (#11516): deletes up to <paramref name="cap"/> stale stamps naming a <c>content_day</c>
    /// and returns their <c>last_seen</c> for the next cursor. NULL-day stamps are <see cref="CursoredDeleteSql"/>'s.
    /// Deleting by heap position with a re-check leaves a refreshed stamp alone.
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
    /// Keep-alive for digests a batch referenced: refreshes stale stamps (<see cref="PayloadDimensionSeen"/>), stamps
    /// unstamped rows, and returns digests with no dimension row (the caller must stop presenting them).
    ///
    /// <para>The wide row's own <c>last_seen</c> is refreshed past
    /// <see cref="PayloadDimensionSeen.WideRowRefreshHours"/>, for an older build that prunes on it.</para>
    ///
    /// <para>Refreshes use <c>FOR UPDATE SKIP LOCKED</c>: there is no single lock order with <see cref="UpsertSql"/>,
    /// the plan map's <c>dim_touch</c> and the GC, so a wait would deadlock. A skipped row counts as present, safely
    /// inside the GC margin.</para>
    ///
    /// <para>The adopt step uses <c>FOR KEY SHARE SKIP LOCKED</c> so a stamp does not outlive a row a GC batch deletes
    /// (#10025) or deadlock through a stamp foreign key (#9304). <c>OFFSET 0</c> stops the planner locking every
    /// wanted wide row (#9304).</para>
    ///
    /// <para>The absent read is a snapshot, so a digest another batch is inserting reports absent, costing one extra
    /// render.</para>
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
    /// Dimension GC batch (#9304): deletes up to <paramref name="cap"/> stale stamps
    /// (<see cref="PayloadDimensionSeen"/>) with their dimension rows, returning stamp values for the next cursor. One
    /// statement, so a timeout rolls both back.
    ///
    /// <para>Picks stamps whose dimension row is stale or missing, so a fresh row takes no cap slot.</para>
    ///
    /// <para>#10025: rows are found by a TID range scan over the heap-page window of sampled digests (every
    /// <see cref="GcPageSampleEvery"/>th), with a key probe outside it, because per-digest PK probes are random reads.
    /// <c>OFFSET 0</c> keeps the planner from turning it back into probes. The window never decides whether a row is
    /// deleted.</para>
    ///
    /// <para><c>last_seen</c> is tested on finding the row and again on the <c>DELETE</c>. A refresh rewrites the
    /// dimension row first (<see cref="TouchSql"/>), so a waiting delete sees it.</para>
    ///
    /// <para>No foreign key ties stamp to row (<see cref="PayloadDimensionSeenForeignKeyDrop"/>). <c>unstamped</c>
    /// deletes stamps by heap position. If a row went but its stamp moved, <c>moved</c> deletes by key, or
    /// <see cref="UpsertSql"/>'s pre-filter would block reinserting it. Row locks come before stamp locks.</para>
    ///
    /// <para>#11516: plan stamps are read <c>FOR UPDATE SKIP LOCKED</c>, because <see cref="RoutedPlanTouchSql"/>
    /// refreshes only the stamp and the <c>DELETE</c> of the plan cannot see it.</para>
    ///
    /// <para>No join between delete outputs: the planner underestimates position-list deletes and picks a nested
    /// loop.</para>
    ///
    /// <para>Stamps with no row (<c>orphan</c>, <c>lone</c>) count against the cap and are returned, so a long run
    /// cannot outlast the statement timeout.</para>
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
