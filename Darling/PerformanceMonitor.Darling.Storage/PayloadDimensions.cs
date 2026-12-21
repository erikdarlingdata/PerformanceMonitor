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
/// The hash-keyed dimension tables that hold query_stats and procedure_stats text and plan payloads once instead of inline on every row (#1767).
///
/// <para>The key is a content digest, not a SQL Server hash: <c>query_plan_hash</c> is shape-only (the same shape with different sniffed
/// parameters has different XML, so the first XML would be pinned), <c>query_hash</c> collapses literal variants, and <c>plan_handle</c>
/// does not determine the statement plan without its offsets.</para>
///
/// <para>The inline columns remain and new rows leave them NULL (#1759). Readers coalesce the inline column with the dim join.</para>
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
    /// How stale a dimension row's <see cref="LastSeenColumn"/> may be before a re-sighting refreshes it (the <c>WHERE NOT EXISTS</c>
    /// pre-filter and the <c>ON CONFLICT ... WHERE</c> guard in <see cref="UpsertSql"/>). <c>last_seen</c> is indexed, so each touch is
    /// non-HOT and costly in WAL (#4503). Must stay no wider than the trailing margin of <see cref="DarlingRetention.ComputeDimensionCutoff"/>.
    /// </summary>
    public const int LastSeenRefreshGuardHours = 6;

    /// <summary>
    /// The GC watermark column both dimension tables share: the newest collection that referenced this content. The write path stamps it
    /// every cycle, so once it passes the fact tables' retention horizon no fact references the content. That makes the sweep an indexed
    /// range scan instead of an anti-join against two hypertables.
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
    /// Per fact table, the SQL predicate "this row carries any payload digest": the OR of its digest columns from <see cref="All"/>.
    /// The #1795 GC bound probe and the V39 partial indexes use exactly this predicate so the probe stays an index-edge read.
    /// A pin test holds the V39 DDL to these strings.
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
    /// Maps a collector's payload column index to the dimension it diverts into, for the binary-COPY write path where column order matters.
    /// Derived by name from the shared collector definition, and throws when a declared column is absent, because a silent miss
    /// would send every payload back inline.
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
    /// The routed read of a plan's content (#11516), written once so every reader takes the same form: a join to the plan's stamp
    /// (<c>collect.query_plan_dim_seen</c>) on <paramref name="digestExpr"/>, then a <c>LEFT JOIN LATERAL</c> that reads the content from
    /// where the stamp says. A stamp with a <c>content_day</c> probes that one partition of <c>collect.plan_content</c>, and a stamp with a
    /// NULL <c>content_day</c> (or no stamp) probes <c>collect.query_plan_dim</c> by primary key. A missing partition or row reads NULL
    /// content, never an error. <c>LIMIT 1 OFFSET 0</c> keeps the probe a nested loop that stops at the first row.
    ///
    /// <para>The result is the subquery <paramref name="contentAlias"/> with <c>query_plan_xml</c> and <c>query_plan_gz</c>, resolved by
    /// <see cref="ResolveContent"/>. <paramref name="stampAlias"/> must not be <c>pc</c>, <c>d</c> or <c>x</c>. The text starts with a newline
    /// and ends without one, so a caller appends it to its <c>FROM</c> clause.</para>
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
    /// the stamp on <paramref name="digestExpr"/>, <c>collect.plan_content</c> on (digest, <c>content_day</c>) and <c>collect.query_plan_dim</c>
    /// on digest when <c>content_day</c> is NULL. Each side is unique on its join columns, so the planner removes all three joins from a
    /// read that selects none of their columns. <c>COALESCE(routed.col, legacy.col)</c> is the content <see cref="RoutedPlanContentLateral"/>
    /// returns, because the alias not read is all NULL (<paramref name="routedAlias"/> for a routed stamp, <paramref name="legacyAlias"/>
    /// otherwise). The text starts with a newline and ends without one.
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
    /// The existence probe (#11516), joined as <see cref="RoutedPlanContentLateral"/> is, projecting <c>1 AS present</c> with <c>LIMIT 1</c>:
    /// <c>{contentAlias}.present IS NOT NULL</c> says the plan has content. A stamp with a <c>content_day</c> reads as present without a
    /// partition probe, so a dangling stamp reads as present until the dangling-stamp sweep runs. A NULL-routed stamp or no stamp probes
    /// <c>collect.query_plan_dim</c> by key.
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
    /// The batch insert of new content: one statement, two array parameters plus the collection timestamp (an Npgsql batch mixing
    /// multi-statement and positional parameters fails silently). A second sighting of the same content writes nothing.
    ///
    /// <para>#9304: it never updates a dimension row. The liveness stamp is on the narrow <see cref="PayloadDimensionSeen"/> row, refreshed by
    /// <see cref="TouchSql"/>. The <c>WHERE NOT EXISTS</c> pre-filter reads the stamp table, so a digest stamped inside
    /// <see cref="LastSeenRefreshGuardHours"/> never reaches the insert.</para>
    ///
    /// <para>The conflict arm (<c>DO UPDATE ... WHERE</c>, true only when the dimension row's own <c>last_seen</c> is more than
    /// <see cref="PayloadDimensionSeen.WideRowRefreshHours"/> behind, as every GC candidate is) locks the row on purpose. A GC batch that
    /// reaches the row later waits, re-reads the new <c>last_seen</c> and skips it. With <c>DO NOTHING</c>, which takes no lock, the GC
    /// could lock the row, <see cref="TouchSql"/> would skip it (<c>SKIP LOCKED</c>), and the GC would delete the stamp with the row while
    /// this batch's fact rows reference it. The wide row is locked before the stamp row, the GC's order, so no deadlock is added (#4249).
    /// A new row's stamp is written by the insert trigger (<see cref="PayloadDimensionSeen.TriggerSql"/>).</para>
    ///
    /// <para>Callers must pass digest-deduplicated arrays in digest order: dedup makes a batch conflict-free with itself, and the order
    /// with its siblings (opposite orders deadlock, 40P01, #1801). <c>PayloadDimensionBatch.ToArrays</c> imposes both, and
    /// <c>ORDER BY u.digest</c> keeps the order whatever join the planner picks (#4249).</para>
    ///
    /// <para>#2069: the compressed-content dim inserts gzip bytes into <see cref="CompressedContentColumn"/> and leaves the text column
    /// NULL. #2171: <paramref name="compressContent"/> false uses the text branch (<c>plan_xml_compression = 'none'</c>).</para>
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
    /// The plan dimension's batch insert (#11516): one statement of two steps. <c>stamped</c> writes the stamp
    /// (<c>collect.query_plan_dim_seen</c>) of every digest with no stamp fresher than <see cref="LastSeenRefreshGuardHours"/>, with
    /// <c>ON CONFLICT DO NOTHING RETURNING digest</c>. The content insert into <c>collect.plan_content</c> takes exactly those digests, so
    /// the stamp and its content commit or roll back together and a digest that already has a stamp writes no content.
    ///
    /// <para><c>day</c> and <c>content_day</c> are the UTC date of <c>$3</c>, the collection timestamp (UTC in a <c>timestamp without time
    /// zone</c>), never the store's clock or session time zone. A day with no partition lands in the DEFAULT partition and the stamp still
    /// names that day. The text branch (<paramref name="compressContent"/> false) writes <c>query_plan_xml</c> and leaves the gzip column NULL.</para>
    ///
    /// <para><c>plan_content</c> holds one row per (digest, day). A digest whose stamp the routed GC deleted can arrive again on the day
    /// its content was copied forward to, so the content insert is <c>ON CONFLICT (digest, day) DO NOTHING</c>.</para>
    ///
    /// <para>The stamp insert's unique check waits for a transaction deleting the same stamp (the GC) and then inserts and wins, so a
    /// re-sighting of a digest the GC is retiring writes its content again. Callers pass the arrays <c>PayloadDimensionBatch.ToArrays</c> returns.</para>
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
    /// The plan dimension's keep-alive (#11516), as <see cref="TouchSql"/> for the text dimension minus the wide row. <c>stamped</c>
    /// refreshes the stamp of every digest more than <see cref="LastSeenRefreshGuardHours"/> stale, routed or not, and never writes
    /// <c>content_day</c>. <c>adopted</c> stamps a digest with no stamp and a legacy row in <c>collect.query_plan_dim</c>, with a NULL
    /// <c>content_day</c>, skipping a row a GC batch holds (<c>FOR KEY SHARE SKIP LOCKED</c>). The legacy row's <c>last_seen</c> is not refreshed.
    ///
    /// <para>The result is the array's digests that are absent: no stamp that names a day, and no legacy row. A stamp with a
    /// <c>content_day</c> reads as present without a partition probe (a dangling one until the sweep deletes it).</para>
    ///
    /// <para>A stale stamp the refresh skipped is absent too (#11570). Both GCs row-lock the stale stamps they are about to delete
    /// (<see cref="CursoredDeleteSql"/> for NULL-routed, <see cref="RoutedStampDeleteSql"/> for routed) and <c>stamped</c> skips a locked
    /// one. Otherwise the touch would read the digest as present and the GC would delete the stamp, leaving the fact with no plan once
    /// the day's partition drops. The collector fetches the plan again, and its stamp insert waits for the GC's delete. Other row locks
    /// without a delete (a concurrent touch, <c>QueryStorePlanMap.TouchAndProbeSql</c>'s <c>dim_touch</c>, a legacy GC batch that keeps the
    /// stamp) cost at most one extra fetch, which writes no content for a stamped digest.</para>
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
    /// cutoff (<c>$1</c>), oldest first, and returns their <c>last_seen</c> values so the caller takes the maximum as the next cursor
    /// (<paramref name="hasCursor"/> adds <c>AND last_seen &gt;= $2</c>). A NULL <c>content_day</c> stamp is the legacy GC's
    /// (<see cref="CursoredDeleteSql"/>). Content rows leave with their day's partition. The delete is by heap position and re-checks
    /// <c>last_seen</c> and <c>content_day</c>, so a stamp refreshed meanwhile (a new position) is left alone.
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
    /// The keep-alive for digests a batch referenced: one statement, an array of digests plus the collection timestamp. It refreshes the
    /// stamp row (<see cref="PayloadDimensionSeen"/>) of every digest more than <see cref="LastSeenRefreshGuardHours"/> stale, writes one
    /// for a dimension row that has none, and returns the array's digests with no dimension row at all (the caller must stop presenting
    /// them). The writer runs it for inserted and found digests too, so every referenced digest is stamped.
    ///
    /// <para>The GC sweep trails by more than the guard, so it cannot delete content a live row references. A continuously referenced digest
    /// takes at most <c>24 / LastSeenRefreshGuardHours</c> stamp updates a day.</para>
    ///
    /// <para>The dimension row's own <c>last_seen</c> is refreshed too when more than <see cref="PayloadDimensionSeen.WideRowRefreshHours"/>
    /// stale, for an older build that prunes on it. No other path updates a dimension row.</para>
    ///
    /// <para>Rows to refresh are chosen and locked in a subquery (<c>FOR UPDATE SKIP LOCKED</c>), so the refresh never waits on a row lock:
    /// there is no single lock order across this statement, <see cref="UpsertSql"/>, the Query Store plan map's <c>dim_touch</c> and the
    /// GC's stamp delete, and a wait would deadlock and roll back a batch. A skipped row correctly counts as present, because its holder is
    /// refreshing it or rolls back and leaves it stale for the next cycle, far inside the GC's margin. The GC cannot hold a live digest's
    /// row: it only reaches stamps at least the guard plus one day behind (<c>DarlingRetention.ComputeDimensionCutoff</c>).</para>
    ///
    /// <para>The adopt step tests the row with <c>FOR KEY SHARE SKIP LOCKED</c> and leaves one a GC batch holds: a stamp for a row that
    /// batch deletes would outlive it (#10025), and on a store with the stamp foreign key back the insert would wait through the key and
    /// deadlock (#9304). The GC adopts it next pass. The stamp test sits behind <c>OFFSET 0</c> so the planner cannot push the locking
    /// test below it and lock every wanted digest's wide row (#9304). A stamp row that does not exist yet is inserted with
    /// <c>DO NOTHING</c>, which takes no lock.</para>
    ///
    /// <para>The absent-digest read is a plain read as the statement began, so a digest another uncommitted batch is inserting reports
    /// absent, which costs one extra render next cycle.</para>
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
    /// The dimension GC's batch (#9304): deletes up to <paramref name="cap"/> stamps (<see cref="PayloadDimensionSeen"/>) behind the cutoff
    /// (<c>$1</c>), oldest first, each with its dimension row, and returns the deleted stamp values so the caller takes the maximum as the
    /// next cursor (<paramref name="hasCursor"/> adds <c>AND last_seen &gt;= $2</c>, the keyset cursor of
    /// <c>DarlingRetention.CursoredRowCappedDeleteSql</c>). One statement, so a timed-out batch rolls back both deletes.
    ///
    /// <para>Which rows: the first <paramref name="cap"/> stamps behind the cutoff whose dimension row's own <c>last_seen</c> is behind it
    /// too, or that have no dimension row. A stale stamp over a fresh dimension row (a store back from an older build) takes no place under
    /// the cap, and <c>more</c> reads past the first <paramref name="cap"/> stamps for as many as were left out.</para>
    ///
    /// <para>Finding the dimension rows (#10025): a primary key probe per digest is a random leaf read of an index that does not stay in
    /// memory on a large store. Rows that age out together sit on a short run of heap pages. The batch probes every
    /// <see cref="GcPageSampleEvery"/>th due digest and the last by key, takes the 5th to 95th percentile of their heap pages as a window,
    /// and reads that window with a TID range scan, keeping the rows whose digest is due. <c>OFFSET 0</c> keeps the window a page read so
    /// the planner cannot turn it back into a key probe per digest. A due digest outside the window gets the key probe, and a window wider
    /// than a quarter of <paramref name="cap"/> pages is not read. The window decides only how a row is found, never whether it is deleted.</para>
    ///
    /// <para>The dimension row's <c>last_seen</c> is tested when the row is found and again on the <c>DELETE</c>, which a concurrent refresh
    /// is re-checked against. Every stamp behind the cutoff is behind <see cref="PayloadDimensionSeen.WideRowRefreshHours"/>, so a refresh
    /// rewrites the dimension row first (<see cref="TouchSql"/>) and the delete, which waited, reads the new version and skips it.</para>
    ///
    /// <para>The stamps (#10025): no foreign key ties a stamp to its row (<see cref="PayloadDimensionSeenForeignKeyDrop"/>). <c>stale</c> and
    /// <c>more</c> carry each stamp's heap position, and <c>unstamped</c> deletes by position the stamps of the digests <c>gone</c> returns,
    /// re-checking <c>last_seen</c>. A stamp refreshed meanwhile has a new position and is skipped. If its row was deleted all the same (the
    /// refresh skipped a row this batch held), <c>moved</c> deletes it by key so no fresh stamp outlives its row and blocks the next insert
    /// of that content (<see cref="UpsertSql"/>'s pre-filter reads the stamp). <c>moved</c> runs no key lookup when <c>unstamped</c> deleted
    /// as many stamps as <c>gone</c> deleted rows. The dimension row is locked before its stamp, as in <see cref="UpsertSql"/>.</para>
    ///
    /// <para>The plan dimension's stamps are locked where read (#11516): a legacy plan's keep-alive refreshes only the stamp
    /// (<see cref="RoutedPlanTouchSql"/>), so the <c>DELETE</c> of <c>gone</c> cannot see the plan was seen again. For that dimension
    /// <c>stale</c> and <c>more</c> read the stamps <c>FOR UPDATE SKIP LOCKED</c>. A stamp under an uncommitted refresh is not judged and
    /// the batch reads on, and a refresh that committed after the snapshot fails the <c>last_seen</c> test. The refresh never waits on the
    /// lock. A skipped stamp behind the cursor is read by the next pass.</para>
    ///
    /// <para>No join between the deletes' outputs: the planner estimates a few rows for every position-list <c>DELETE</c>, so such a join
    /// plans as a nested loop (625 million comparisons for 25,000 rows). <c>moved</c> compares counts and groups the two outputs' digests
    /// (one that <c>gone</c> returned and <c>unstamped</c> did not appears once), and <c>lone</c> reads on its own. The one join on a delete's
    /// output, <c>gone</c> to <c>due</c>, has <c>due</c> on its other side, estimated from the stamp index.</para>
    ///
    /// <para>Stamps with no dimension row (deleted by an operator, or an older build after a rollback): <c>orphan</c> is the <c>stale</c>
    /// stamps with no row, <c>more</c> takes one it reads past as it takes a due row, and <c>lone</c> deletes them by position, re-checking
    /// <c>last_seen</c>. They take a place under the cap and are returned, so a run of them at the bottom of the stamp index costs a batch no
    /// more than its cap and the cursor moves past. Without counting them each pass would look them all up again and a long run would
    /// outlast the statement timeout. The caller's row count includes them.</para>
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
