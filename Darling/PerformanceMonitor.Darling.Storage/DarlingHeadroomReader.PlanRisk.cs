/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.PerfCast;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The plan of one query hash read from the samples of its ranked database among the hash's newest
/// <see cref="DarlingHeadroomReader.PlanRiskWalkRows"/> inside the lookback (#10535, #11115). <paramref name="Xml"/> is null when none was read, and <paramref name="TooLarge"/> then says one of those samples was not
/// stored for its size and no backlog copy was read.</summary>
public sealed record PlanRiskStoredPlan(string QueryHash, string? Xml, string? DatabaseName, bool FromBacklog, bool TooLarge);

/// <summary>The plans of the candidates and the highest grant among their newest samples (#10535).</summary>
public sealed record PlanRiskPlansRead(IReadOnlyDictionary<string, PlanRiskStoredPlan> Plans, long? LargestGrantGivenKb);

/// <summary>One query hash's spilling query_stats rows of its ranked database in the spill reach (#10535, #13485): <paramref name="Spills"/> sums their delta_spills and
/// <paramref name="Executions"/> their delta_execution_count, the executions of the intervals that spilled.
/// <paramref name="OtherDatabases"/> counts the other databases the hash spilled in, rows with no database name as one. The three
/// figures are 0 and null when only those spilled.</summary>
public sealed record PlanRiskSpill(string QueryHash, long Spills, long Executions, DateTime? LastSpillUtc, int OtherDatabases = 0);

/// <summary>One plan-risk candidate: a query hash and its query_stats CPU over the lookback's hours holding a CPU sample, summed across
/// its databases (#10535). <paramref name="DatabaseName"/> is the database with the most of that CPU, ties to the name that sorts first
/// ordinal, and <paramref name="OtherDatabases"/> counts its other named databases with CPU in those hours (#11115, #11116).
/// <paramref name="UnnamedCpu"/> says rows with no database name held CPU above 0 for it in those hours (#11150).</summary>
public sealed record PlanRiskCandidateCpu(string QueryHash, double CpuMs, string? DatabaseName = null, int OtherDatabases = 0, bool UnnamedCpu = false);

public static partial class DarlingHeadroomReader
{
    /// <summary>The most plan-risk candidates the section reads, the ceilings display count.</summary>
    public const int PlanRiskCandidates = 10;

    /// <summary>
    /// How many of a candidate's newest query_stats samples the plan read looks at (#10535, #11115): its ranked database's samples among the
    /// hash's newest <see cref="PlanRiskWalkRows"/> inside the lookback. A hash whose newest 100 samples carry no plan has plan capture off or
    /// its plan too large, and an older plan would belong to a query that has since changed.
    /// </summary>
    public const int PlanRiskRecentRows = 100;

    /// <summary>
    /// Rows the plan read walks per candidate (#11115): the hash's newest samples across all databases, of which the ranked
    /// database's are kept. A wider walk reaches older chunks and decompresses them, since the database is not in the index.
    /// A ranked database with no sample among these reads no plan and counts in plans_missing.
    /// </summary>
    public const int PlanRiskWalkRows = PlanRiskRecentRows;

    /// <summary>
    /// How many times the plan read runs for a hash whose picked plan is gzip content that inflates to no content (#10992). The store
    /// cannot inflate gzip, so the digest is excluded after the read and the read runs again, picking the next older sample. A hash still
    /// without content after this many reads counts in plans_missing.
    /// </summary>
    public const int PlanRiskPickRounds = 3;

    /// <summary>
    /// Plan content (#10992): any character other than XML whitespace and U+FEFF (#11011), matching the store's
    /// <c>~ '[^ \t\r\n\uFEFF]'</c> in <see cref="PlanRiskPlanReadSql"/>. U+FEFF is blank because the gzip read drops a
    /// leading one (<see cref="PayloadDimensions.DecompressContent"/>, <see cref="DarlingPlanRiskRead.WithoutLeadingBom"/>).
    /// The store cannot look inside gzip, so a BOM-only gzip sample is picked and excluded, spending one of the
    /// <see cref="PlanRiskPickRounds"/> reads.
    /// </summary>
    internal static bool HasPlanContent(string? text) => text is not null && text.AsSpan().IndexOfAnyExcept(" \t\r\n\uFEFF") >= 0;

    /// <summary>
    /// The plan read (#10535), one statement for every candidate. $1 server_id, $2 hashes (text[]), $3 as_of, $4 capture cap
    /// bytes, $5 lookback start, $6 <see cref="PlanRiskRecentRows"/>, $7 digests whose gzip inflated to no content (bytea[]),
    /// $8 each hash's database (text[], in $2's order, null for no name), $9 <see cref="PlanRiskWalkRows"/>.
    /// <list type="bullet">
    /// <item>recent: each hash's rows in its database among its newest $9 rows in ($5, $3] (#11115), at most $6. One index
    /// walk per hash (idx_query_stats_server_hash_time), ordered by collection_time alone with FETCH FIRST (SELECT $9) ROWS
    /// WITH TIES (#11404), the database a filter then LIMIT $6. No content test in the walk. Ties keep picked's order (#10978), so the
    /// cut keeps the larger grants.</item>
    /// <item>picked: the newest of those whose plan is stored (inline, or a digest with content), ties by max_grant_kb,
    /// digest, collection_id (#10978). Pruned dimension rows, blank content (#10992, <see cref="HasPlanContent"/>), zero
    /// gzip bytes and $7 digests are passed over for an older readable sample. The content test reads the first 64 characters
    /// and the whole text only if blank, routed by the digest (<see cref="PayloadDimensions.RoutedPlanContentLateral"/>).</item>
    /// <item>too_large: rows over the capture cap. With no picked row, their backlog keys are probed on
    /// oversized_plan_backlog's primary key (never by query_hash), captured in ($5, $3], newest with content (#10992).</item>
    /// <item>largest_grant_kb: highest max_grant_kb over all recent rows, context only.</item>
    /// </list>
    /// </summary>
    internal static readonly string PlanRiskPlanReadSql = $@"
WITH recent AS MATERIALIZED (
    SELECT
        h.query_hash,
        r.collection_id,
        r.collection_time,
        r.query_plan_digest,
        r.has_inline,
        r.query_plan_xml_bytes,
        r.max_grant_kb,
        r.plan_handle,
        r.sql_handle,
        r.statement_start_offset,
        r.statement_end_offset,
        r.database_name
    FROM unnest($2::text[], $8::text[]) AS h(query_hash, database_name)
    CROSS JOIN LATERAL (
        SELECT
            k.collection_id,
            k.collection_time,
            k.query_plan_digest,
            k.query_plan_xml IS NOT NULL AND (substr(k.query_plan_xml, 1, 64) ~ '[^ \t\r\n\uFEFF]' OR k.query_plan_xml ~ '[^ \t\r\n\uFEFF]') AS has_inline,
            k.query_plan_xml_bytes,
            k.max_grant_kb,
            k.plan_handle,
            k.sql_handle,
            k.statement_start_offset,
            k.statement_end_offset,
            k.database_name
        FROM (
            SELECT w.*
            FROM (
                SELECT w0.*
                FROM (
                    SELECT
                        s.collection_id,
                        s.collection_time,
                        s.query_plan_digest,
                        s.query_plan_xml,
                        s.query_plan_xml_bytes,
                        s.max_grant_kb,
                        s.plan_handle,
                        s.sql_handle,
                        s.statement_start_offset,
                        s.statement_end_offset,
                        s.database_name
                    FROM collect.query_stats AS s
                    WHERE s.server_id = $1
                    AND   s.query_hash = h.query_hash
                    AND   s.collection_time > $5
                    AND   s.collection_time <= $3
                    /* #12831: a limit the planner knows is pushed into a compressed chunk's sort, which then fails on WITH TIES. */
                    ORDER BY s.collection_time DESC FETCH FIRST (SELECT $9) ROWS WITH TIES
                ) AS w0
                ORDER BY w0.collection_time DESC, w0.max_grant_kb DESC NULLS LAST, w0.query_plan_digest DESC NULLS LAST, w0.collection_id DESC
                LIMIT $9
            ) AS w
            WHERE w.database_name IS NOT DISTINCT FROM h.database_name
            ORDER BY w.collection_time DESC, w.max_grant_kb DESC NULLS LAST, w.query_plan_digest DESC NULLS LAST, w.collection_id DESC
            LIMIT $6
        ) AS k
    ) AS r
),
picked AS (
    SELECT DISTINCT ON (r.query_hash)
        r.query_hash,
        r.collection_id,
        r.collection_time,
        r.query_plan_digest,
        r.has_inline,
        r.database_name
    FROM recent AS r
    WHERE r.has_inline
    OR    EXISTS
          (
              SELECT 1
              FROM (SELECT 1 AS one) AS o{PayloadDimensions.RoutedPlanContentLateral("cs", "r.query_plan_digest", "c")}
              WHERE (substr(c.query_plan_xml, 1, 64) ~ '[^ \t\r\n\uFEFF]' OR c.query_plan_xml ~ '[^ \t\r\n\uFEFF]' OR octet_length(c.query_plan_gz) > 0)
              AND   NOT (r.query_plan_digest = ANY($7::bytea[]))
          )
    ORDER BY r.query_hash, r.collection_time DESC, r.max_grant_kb DESC NULLS LAST, r.query_plan_digest DESC NULLS LAST, r.collection_id DESC
),
too_large AS (
    SELECT DISTINCT
        r.query_hash,
        r.plan_handle,
        r.sql_handle,
        r.statement_start_offset,
        r.statement_end_offset
    FROM recent AS r
    WHERE r.query_plan_xml_bytes > $4
),
backlog AS (
    SELECT DISTINCT ON (t.query_hash)
        t.query_hash,
        o.plan_xml,
        o.database_name
    FROM too_large AS t
    JOIN collect.oversized_plan_backlog AS o
      ON  o.server_id = $1
      AND o.collector_name = 'query_stats'
      AND o.plan_handle = t.plan_handle
      AND o.sql_handle = t.sql_handle
      AND o.statement_start_offset = t.statement_start_offset
      AND o.statement_end_offset = t.statement_end_offset
    WHERE NOT EXISTS (SELECT 1 FROM picked AS p WHERE p.query_hash = t.query_hash)
    AND   (substr(o.plan_xml, 1, 64) ~ '[^ \t\r\n\uFEFF]' OR o.plan_xml ~ '[^ \t\r\n\uFEFF]')
    AND   o.captured_at <= $3
    AND   o.captured_at > $5
    ORDER BY t.query_hash, o.captured_at DESC
)
SELECT
    h.query_hash,
    p.query_hash IS NOT NULL AS picked,
    i.query_plan_xml AS inline_xml,
    d.query_plan_xml AS dim_xml,
    d.query_plan_gz AS dim_gz,
    coalesce(p.database_name, b.database_name) AS database_name,
    b.plan_xml AS backlog_xml,
    EXISTS (SELECT 1 FROM too_large AS t WHERE t.query_hash = h.query_hash) AS too_large,
    (SELECT max(r.max_grant_kb) FROM recent AS r)::bigint AS largest_grant_kb,
    p.query_plan_digest AS digest
FROM unnest($2::text[]) AS h(query_hash)
LEFT JOIN picked AS p
  ON p.query_hash = h.query_hash
{PayloadDimensions.RoutedPlanContentLateral("ds", "CASE WHEN NOT p.has_inline THEN p.query_plan_digest END", "d")}
LEFT JOIN LATERAL (
    SELECT s.query_plan_xml
    FROM collect.query_stats AS s
    WHERE p.has_inline
    AND   s.server_id = $1
    AND   s.query_hash = p.query_hash
    AND   s.collection_time = p.collection_time
    AND   s.collection_id = p.collection_id
    AND   s.query_plan_xml IS NOT NULL
    LIMIT 1
) AS i ON true
LEFT JOIN backlog AS b
  ON b.query_hash = h.query_hash";

    /// <summary>
    /// The spilling rows of each hash in $2, one row per database, inside ($3, $4], by the rule QUERY_SPILLS counts a spilling query by (as
    /// <see cref="CeilingsLinksSql"/>'s spill arm): a row that ran and spilled. Rows are instants, so the window is open at its start and
    /// closed at as_of. spills sums delta_spills and executions sums delta_execution_count over those rows only.
    /// </summary>
    internal const string PlanRiskSpillsSql = @"
SELECT
    s.query_hash,
    sum(s.delta_spills)::bigint AS spills,
    sum(s.delta_execution_count)::bigint AS executions,
    max(s.collection_time) AS last_spill,
    s.database_name
FROM collect.query_stats AS s
WHERE s.server_id = $1
AND   s.query_hash = ANY($2::text[])
AND   s.collection_time > $3
AND   s.collection_time <= $4
AND   s.delta_execution_count > 0
AND   s.delta_spills > 0
GROUP BY s.query_hash, s.database_name";

    /// <summary>
    /// The plans of <paramref name="queries"/> from each hash's samples in its database (null matches rows with no name)
    /// among its newest <see cref="PlanRiskWalkRows"/> in (<paramref name="lookbackStart"/>, <paramref name="asOf"/>], the
    /// backlog copy for a too-large one, and the highest grant (<see cref="PlanRiskPlanReadSql"/>). Re-run only for hashes
    /// whose gzip was empty, at most <see cref="PlanRiskPickRounds"/> times. The grant is the first read's.
    /// </summary>
    public static async Task<PlanRiskPlansRead> ReadPlanRiskPlansAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<(string QueryHash, string? DatabaseName)> queries, DateTime lookbackStart,
        DateTime asOf, long captureCapBytes, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(queries);
        /* One database per hash: the first one given for it. */
        var databaseOf = new Dictionary<string, string?>(StringComparer.Ordinal);
        foreach (var (hash, database) in queries)
        {
            if (!string.IsNullOrEmpty(hash))
            {
                databaseOf.TryAdd(hash, database);
            }
        }

        var plans = new Dictionary<string, PlanRiskStoredPlan>(StringComparer.Ordinal);
        if (databaseOf.Count == 0)
        {
            return new PlanRiskPlansRead(plans, null);
        }

        long? largest = null;
        var excluded = new List<byte[]>();
        string[] pending = databaseOf.Keys.ToArray();
        for (int round = 0; round < PlanRiskPickRounds && pending.Length > 0; round++)
        {
            var again = new List<string>();
            await using var command = postgres.CreateCommand(PlanRiskPlanReadSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, pending);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(asOf, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(captureCapBytes);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(lookbackStart, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(PlanRiskRecentRows);
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Bytea, excluded.ToArray());
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, pending.Select(h => databaseOf[h]).ToArray());
            command.Parameters.AddWithValue(PlanRiskWalkRows);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                string hash = reader.GetString(0);
                bool picked = reader.GetBoolean(1);
                string? database = reader.IsDBNull(5) ? null : reader.GetString(5);
                if (round == 0 && !reader.IsDBNull(8))
                {
                    largest = reader.GetInt64(8);
                }

                if (picked)
                {
                    if (!reader.IsDBNull(2))
                    {
                        plans[hash] = new PlanRiskStoredPlan(hash, reader.GetString(2), database, false, false);
                        continue;
                    }

                    /* #10992: dimension text with no content is no content, so the gzip bytes are read instead (ResolveContent prefers
                       any text, the empty string too). Gzip that does not inflate is an unreadable plan and counts in plans_missing. */
                    string? dimXml = reader.IsDBNull(3) ? null : reader.GetString(3);
                    string? xml;
                    try
                    {
                        xml = PayloadDimensions.ResolveContent(HasPlanContent(dimXml) ? dimXml : null, reader.IsDBNull(4) ? null : reader.GetFieldValue<byte[]>(4));
                    }
                    catch (InvalidDataException)
                    {
                        xml = null;
                    }

                    plans[hash] = new PlanRiskStoredPlan(hash, HasPlanContent(xml) ? xml : null, database, false, false);
                    if (xml is not null && !HasPlanContent(xml) && !reader.IsDBNull(9))
                    {
                        /* Gzip content that inflates to no content: the digest is excluded and the hash read again. */
                        excluded.Add(reader.GetFieldValue<byte[]>(9));
                        again.Add(hash);
                    }

                    continue;
                }

                string? backlog = reader.IsDBNull(6) ? null : reader.GetString(6);
                plans[hash] = new PlanRiskStoredPlan(hash, backlog, database, backlog is not null, backlog is null && reader.GetBoolean(7));
            }

            pending = again.ToArray();
        }

        return new PlanRiskPlansRead(plans, largest);
    }

    /// <summary>The spills of each of <paramref name="queries"/> in its database (null matches rows with no name) inside
    /// (<paramref name="from"/>, <paramref name="asOf"/>], and how many other databases its hash spilled in.</summary>
    public static async Task<IReadOnlyDictionary<string, PlanRiskSpill>> ReadPlanRiskSpillsAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<(string QueryHash, string? DatabaseName)> queries, DateTime from, DateTime asOf,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(queries);
        var databaseOf = new Dictionary<string, string?>(StringComparer.Ordinal);
        foreach (var (hash, database) in queries)
        {
            if (!string.IsNullOrEmpty(hash))
            {
                databaseOf.TryAdd(hash, database);
            }
        }

        var spills = new Dictionary<string, PlanRiskSpill>(StringComparer.Ordinal);
        if (databaseOf.Count == 0)
        {
            return spills;
        }

        await using var command = postgres.CreateCommand(PlanRiskSpillsSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, databaseOf.Keys.ToArray());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(asOf, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string hash = reader.GetString(0);
            string? database = reader.IsDBNull(4) ? null : reader.GetString(4);
            var spill = spills.GetValueOrDefault(hash) ?? new PlanRiskSpill(hash, 0, 0, null);
            spills[hash] = string.Equals(database, databaseOf[hash], StringComparison.Ordinal)
                ? spill with
                {
                    Spills = reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                    Executions = reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                    LastSpillUtc = DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc),
                }
                : spill with { OtherDatabases = spill.OtherDatabases + 1 };
        }

        return spills;
    }

    /* The ranking statement's hours: the lookback hours in $4 that hold a SQL Server CPU sample, by the split's own rules
       (CeilingsSplitSql), each arm's semi-join, with no split rows returned. */
    private const string PlanRiskRankHours = @"
WITH hours AS (
    SELECT DISTINCT date_trunc('hour', coalesce(u.sample_time_utc, u.collection_time)) AS hour_utc
    FROM collect.cpu_utilization_stats AS u
    WHERE u.server_id = $1
    AND   u.collection_time >= $2 - interval '2 hours'
    AND   u.collection_time < $3
    AND   coalesce(u.sample_time_utc, u.collection_time) >= $2
    AND   coalesce(u.sample_time_utc, u.collection_time) < $3
    AND   u.sqlserver_cpu_utilization IS NOT NULL
    AND   date_trunc('hour', coalesce(u.sample_time_utc, u.collection_time)) = ANY($4::timestamp[])
),";

    /* #11048: the ranking's hours as the caller hands them, for a caller whose CPU read already holds the hours with a SQL Server CPU
       sample by those rules, so the statement does not scan the raw CPU rows again. */
    private const string PlanRiskRankGivenHours = @"
WITH hours AS (
    SELECT DISTINCT h.hour_utc
    FROM unnest($4::timestamp[]) AS h (hour_utc)
),";

    /// <summary>The hashes the ranking keeps, as one value each arm's scan of the database pass takes as a condition on the hash.</summary>
    private const string PlanRiskRankKept = "ANY (ARRAY(SELECT k.consumer_key FROM ranked AS k))";

    /// <summary>
    /// The plan-risk candidates in one statement (#10535), over the hours holding a CPU sample
    /// (<paramref name="hoursCte"/>), in two passes over <paramref name="arms"/> (false: hash, true: database). The hash pass
    /// keeps the $5 hashes with most CPU, ties to the smaller hash. The database pass groups only the kept hashes (#11127).
    /// <para>Each kept hash's database is the one with most CPU, ties to the ordinal-first name, null last (#11115).
    /// other_databases counts other NAMED databases with CPU (#11116). unnamed_cpu says nameless rows had CPU (#11150).
    /// <paramref name="ranked"/> is the caller's own hash pass (days form, #11206), else
    /// <see cref="PlanRiskRankHashPass"/>.</para>
    /// </summary>
    private static string PlanRiskRankSql(Func<bool, string> arms, string hoursCte = PlanRiskRankHours, string? ranked = null) =>
        hoursCte + (ranked ?? PlanRiskRankHashPass(arms)) + $@"
per AS ({arms(true)}
),
by_database AS (
    SELECT p.consumer_key, p.database_name, sum(p.cpu_ms) AS cpu_ms
    FROM per AS p
    GROUP BY p.consumer_key, p.database_name
)
SELECT
    r.consumer_key,
    r.cpu_ms,
    r.database_name,
    greatest(r.named_databases - CASE WHEN r.database_name IS NULL THEN 0 ELSE 1 END, 0)::integer AS other_databases,
    r.unnamed_cpu
FROM (
    SELECT
        b.consumer_key,
        sum(b.cpu_ms) AS cpu_ms,
        (array_agg(b.database_name ORDER BY b.cpu_ms DESC, b.database_name COLLATE ""C"" NULLS LAST) FILTER (WHERE b.cpu_ms > 0))[1] AS database_name,
        count(*) FILTER (WHERE b.cpu_ms > 0 AND b.database_name IS NOT NULL) AS named_databases,
        coalesce(bool_or(b.database_name IS NULL AND b.cpu_ms > 0), false) AS unnamed_cpu
    FROM by_database AS b
    GROUP BY b.consumer_key
    HAVING sum(b.cpu_ms) > 0
) AS r
ORDER BY r.cpu_ms DESC, r.consumer_key
LIMIT $5";

    /// <summary>
    /// The hash pass of <see cref="PlanRiskRankSql"/>: each arm's per-hash rows (per_hash), then the $5 hashes with the most CPU in all, ties
    /// to the smaller hash (ranked).
    /// </summary>
    private static string PlanRiskRankHashPass(Func<bool, string> arms) => $@"
per_hash AS ({arms(false)}
),
ranked AS (
    SELECT p.consumer_key
    FROM per_hash AS p
    GROUP BY p.consumer_key
    HAVING sum(p.cpu_ms) > 0
    ORDER BY sum(p.cpu_ms) DESC, p.consumer_key
    LIMIT $5
),";

    /// <summary>
    /// The raw query_stats rows in one time range (<paramref name="time"/>) whose collection_time hour is one of the ranking's hours, CPU
    /// per hash or, with <paramref name="byDatabase"/>, per hash and database over the kept hashes' rows only. Each row is counted by the
    /// ceilings read's own rules (<see cref="CeilingsRawCpuMs"/> and <see cref="PerfCastRawCpu.Counts"/>).
    /// </summary>
    private static string PlanRiskRankRawArm(string time, bool byDatabase) => $@"
    SELECT
        {QueryKey} AS consumer_key,{(byDatabase ? @"
        s.database_name," : "")}
        {CeilingsRawCpuMs} AS cpu_ms
    FROM collect.query_stats AS s
    WHERE s.server_id = $1
    AND   {time}
    AND   date_trunc('hour', s.collection_time) IN (SELECT h.hour_utc FROM hours AS h)
    AND   s.delta_worker_time IS NOT NULL
    AND   s.sample_interval_seconds IS DISTINCT FROM 0
    AND   {PerfCastRawCpu.Counts("s.")}
    AND   {QueryFilter}{(byDatabase ? $@"
    AND   {QueryKey} = {PlanRiskRankKept}
    GROUP BY 1, 2" : @"
    GROUP BY 1")}";

    /// <summary>The ranking over the raw query_stats rows only, [$2, $3], a row collected at as_of in (#10677).</summary>
    internal static readonly string PlanRiskRankRawSql = PlanRiskRankRawSqlOver(PlanRiskRankHours);

    /// <summary><see cref="PlanRiskRankRawSql"/> over the caller's hours in $4 (#11048).</summary>
    internal static readonly string PlanRiskRankRawGivenHoursSql = PlanRiskRankRawSqlOver(PlanRiskRankGivenHours);

    private static string PlanRiskRankRawSqlOver(string hoursCte) =>
        PlanRiskRankSql(byDatabase => PlanRiskRankRawArm("s.collection_time >= $2 AND s.collection_time <= $3", byDatabase), hoursCte);

    /// <summary>
    /// The ranking over the stitched hourly (<see cref="CeilingsRollupPlaceholder"/>, alias f) for its whole hours [$6, $7) and the raw
    /// query_stats rows at the edges, [$2, $6) and [$7, $3]. A bucket counts only when its hour holds a CPU sample (the semi-join on
    /// hours), so each arm reads the same hours.
    /// </summary>
    internal static readonly string PlanRiskRankStitchedSql = PlanRiskRankStitchedSqlOver(PlanRiskRankHours);

    /// <summary><see cref="PlanRiskRankStitchedSql"/> over the caller's hours in $4 (#11048).</summary>
    internal static readonly string PlanRiskRankStitchedGivenHoursSql = PlanRiskRankStitchedSqlOver(PlanRiskRankGivenHours);

    private static string PlanRiskRankStitchedSqlOver(string hoursCte) => PlanRiskRankSql(byDatabase => $@"
{PlanRiskRankRawArm("s.collection_time >= $2 AND s.collection_time < $6", byDatabase)}
    UNION ALL
    SELECT
        f.query_hash AS consumer_key,{(byDatabase ? @"
        f.database_name," : "")}
        sum(f.worker_time_sum)::double precision / 1000.0 AS cpu_ms
    FROM {CeilingsRollupPlaceholder}
    WHERE f.server_id = $1
    AND   f.bucket >= $6
    AND   f.bucket < $7
    AND   f.bucket IN (SELECT h.hour_utc FROM hours AS h)
    AND   f.worker_time_sum IS NOT NULL
    AND   f.query_hash IS NOT NULL{(byDatabase ? $@"
    AND   f.query_hash = {PlanRiskRankKept}
    GROUP BY f.query_hash, f.database_name" : @"
    GROUP BY f.query_hash")}
    UNION ALL
{PlanRiskRankRawArm("s.collection_time >= $7 AND s.collection_time <= $3", byDatabase)}", hoursCte);

    /// <summary>The io daily the day arm reads (alias d), in <see cref="PlanRiskRankStitchedDaysSql"/>.</summary>
    internal const string PlanRiskDailyPlaceholder = "$DAILY$";

    /* #11206: each day of [$8, $9), the midnights the route found inside the rollup's whole hours and inside the io daily's coverage, that
       holds a CPU hour, and whether all 24 of its hours hold one. A day with an hour outside `hours` is read from the io hourly, so the hour
       lacking a sample is not counted. */
    private const string PlanRiskRankDays = @"
days AS (
    SELECT
        date_trunc('day', h.hour_utc) AS day_utc,
        count(*) = 24 AS whole
    FROM hours AS h
    WHERE h.hour_utc >= $8
    AND   h.hour_utc < $9
    GROUP BY date_trunc('day', h.hour_utc)
),";

    /// <summary>
    /// #11206: <see cref="PlanRiskRankStitchedSql"/> with the rollup's full days read from the io daily
    /// (<see cref="PlanRiskDailyPlaceholder"/>): days of [$8, $9) whose 24 hours all hold a CPU sample come from the daily,
    /// other hours of [$6, $7) from the hourly, so full days' buckets are never decompressed. The arm sums both sources
    /// before converting to ms, so rows match the stitched form, ties included. $8 must be at or below $9, else the hourly
    /// ranges overlap.
    /// </summary>
    internal static readonly string PlanRiskRankStitchedDaysSql = PlanRiskRankStitchedDaysSqlOver(PlanRiskRankHours);

    /// <summary><see cref="PlanRiskRankStitchedDaysSql"/> over the caller's hours in $4 (#11048).</summary>
    internal static readonly string PlanRiskRankStitchedDaysGivenHoursSql = PlanRiskRankStitchedDaysSqlOver(PlanRiskRankGivenHours);

    private static string PlanRiskRankDayRollupScan(string time, bool byDatabase) => $@"
        SELECT
            f.query_hash,{(byDatabase ? @"
            f.database_name," : "")}
            f.worker_time_sum
        FROM {CeilingsRollupPlaceholder}
        WHERE f.server_id = $1
        AND   {time}
        AND   f.bucket IN (SELECT h.hour_utc FROM hours AS h)
        AND   f.worker_time_sum IS NOT NULL
        AND   f.query_hash IS NOT NULL{(byDatabase ? $@"
        AND   f.query_hash = {PlanRiskRankKept}" : "")}";

    /* The hash pass reads the whole days in one range scan. The database pass probes them once per kept hash, as the io daily is compressed
       by query_hash. */
    private static string PlanRiskRankDailyScan(bool byDatabase) => byDatabase ? $@"
        SELECT
            k.consumer_key AS query_hash,
            q.database_name,
            q.worker_time_sum
        FROM ranked AS k
        CROSS JOIN LATERAL
        (
            SELECT
                d.database_name,
                d.worker_time_sum
            FROM {PlanRiskDailyPlaceholder}
            WHERE d.server_id = $1
            AND   d.query_hash = k.consumer_key
            AND   d.bucket >= $8
            AND   d.bucket < $9
            AND   d.bucket IN (SELECT y.day_utc FROM days AS y WHERE y.whole)
            AND   d.worker_time_sum IS NOT NULL
            OFFSET 0
        ) AS q" : $@"
        SELECT
            d.query_hash,
            d.worker_time_sum
        FROM {PlanRiskDailyPlaceholder}
        WHERE d.server_id = $1
        AND   d.bucket >= $8
        AND   d.bucket < $9
        AND   d.bucket IN (SELECT y.day_utc FROM days AS y WHERE y.whole)
        AND   d.worker_time_sum IS NOT NULL
        AND   d.query_hash IS NOT NULL";

    private static string PlanRiskRankDaysLowRaw(bool byDatabase) => PlanRiskRankRawArm("s.collection_time >= $2 AND s.collection_time < $6", byDatabase);

    private static string PlanRiskRankDaysHighRaw(bool byDatabase) => PlanRiskRankRawArm("s.collection_time >= $7 AND s.collection_time <= $3", byDatabase);

    /* The rollup arm, per hash or per hash and database. worker_time_sum is numeric (the io hourly and io daily sum a bigint column) but
       holds whole numbers, so the ::bigint cast is exact and sum(bigint) is cheaper than sum(numeric) (#11206, #11311). */
    private static string PlanRiskRankDaysRollupArm(bool byDatabase) => $@"
    SELECT
        r.query_hash AS consumer_key,{(byDatabase ? @"
        r.database_name," : "")}
        sum(r.worker_time_sum::bigint)::double precision / 1000.0 AS cpu_ms{PlanRiskRankDaysRollupRows(byDatabase)}{(byDatabase ? @"
    GROUP BY r.query_hash, r.database_name" : @"
    GROUP BY r.query_hash")}";

    /* The rollup arm's source rows (alias r), one per io daily day, io hourly bucket and hash (and database): the arm's own FROM clause,
       and the hash pass's rows before they are summed (#11404). */
    private static string PlanRiskRankDaysRollupRows(bool byDatabase) => $@"
    FROM
    ({PlanRiskRankDailyScan(byDatabase)}
        UNION ALL{PlanRiskRankDayRollupScan("f.bucket >= $6 AND f.bucket < $8", byDatabase)}
        UNION ALL{PlanRiskRankDayRollupScan("f.bucket >= $9 AND f.bucket < $7", byDatabase)}
        UNION ALL
        SELECT
            p.query_hash,{(byDatabase ? @"
            p.database_name," : "")}
            p.worker_time_sum
        FROM days AS y
        CROSS JOIN LATERAL
        ({PlanRiskRankDayRollupScan("f.bucket >= y.day_utc AND f.bucket < y.day_utc + interval '1 day'", byDatabase)}
            OFFSET 0
        ) AS p
        WHERE NOT y.whole
    ) AS r";

    /* #11206, #11404: the days form's hash pass in one aggregate. One row per rollup source row (microseconds, cpu_us) and one per raw arm
       hash (milliseconds, cpu_ms) are grouped by hash once, and the groups are cut on the two sums, ties to the smaller hash. The rollup's
       microseconds are whole numbers, summed exactly in double and converted to ms once, then the raw ms are added: the same two operands
       as the rollup arm's per-hash cpu_ms plus the raw arms' per-hash total, so ranks and ties do not move. A hash with CPU in one source
       only still ranks. The raw and stitched forms keep PlanRiskRankHashPass (#11311). */
    private static string PlanRiskRankDaysRanked() => $@"
ranked AS (
    SELECT u.consumer_key
    FROM (
        SELECT
            r.query_hash AS consumer_key,
            r.worker_time_sum::bigint::double precision AS cpu_us,
            NULL::double precision AS cpu_ms{PlanRiskRankDaysRollupRows(false)}
        UNION ALL
        SELECT
            p.consumer_key,
            NULL::double precision AS cpu_us,
            p.cpu_ms
        FROM ({PlanRiskRankDaysLowRaw(false)}
            UNION ALL
{PlanRiskRankDaysHighRaw(false)}
        ) AS p
    ) AS u
    GROUP BY u.consumer_key
    HAVING coalesce(sum(u.cpu_us), 0) / 1000.0 + coalesce(sum(u.cpu_ms), 0) > 0
    ORDER BY coalesce(sum(u.cpu_us), 0) / 1000.0 + coalesce(sum(u.cpu_ms), 0) DESC, u.consumer_key
    LIMIT $5
),";

    /* Both days forms, the one over the hours CTE and the one over the caller's hours, come from here. The arms are the database pass's:
       the hash pass is PlanRiskRankDaysRanked. */
    private static string PlanRiskRankStitchedDaysSqlOver(string hoursCte) => PlanRiskRankSql(byDatabase => $@"
{PlanRiskRankDaysLowRaw(byDatabase)}
    UNION ALL{PlanRiskRankDaysRollupArm(byDatabase)}
    UNION ALL
{PlanRiskRankDaysHighRaw(byDatabase)}", hoursCte + PlanRiskRankDays, PlanRiskRankDaysRanked());

    /// <summary>
    /// #11206: the full-day range [From, To) read from the io daily for whole rollup hours [<paramref name="rollupFrom"/>,
    /// <paramref name="rollupTo"/>), or null to use the rollup. Only a read of the io hourly alone
    /// (<paramref name="relation"/>) has one, with a measured daily floor and ceiling
    /// (<see cref="RollupCoverage.IoDailyFor"/>). The statement decides which days are full
    /// (<see cref="PlanRiskRankDays"/>).
    /// </summary>
    internal static (DateTime From, DateTime To)? PlanRiskDayRange(RollupCoverage coverage, string? relation, DateTime rollupFrom, DateTime rollupTo)
    {
        ArgumentNullException.ThrowIfNull(coverage);
        const string daily = TimescaleSupport.QueryStatsIoDailyView;
        if (!string.Equals(relation, "collect." + TimescaleSupport.QueryStatsIoHourlyView + " AS f", StringComparison.Ordinal))
        {
            return null;
        }

        var from = CeilingDay(rollupFrom);
        if (!string.Equals(coverage.IoDailyFor(TimescaleSupport.QueryStatsIntervalDailyView, from), daily, StringComparison.Ordinal)
            || coverage.FloorOf(daily) is not DateTime floor
            || coverage.CeilingOf(daily) is not DateTime ceiling)
        {
            return null;
        }

        var floorDay = CeilingDay(floor);
        from = floorDay > from ? floorDay : from;
        var to = rollupTo.Date < ceiling.Date ? rollupTo.Date : ceiling.Date;
        return to > from
            ? (DateTime.SpecifyKind(from, DateTimeKind.Unspecified), DateTime.SpecifyKind(to, DateTimeKind.Unspecified))
            : null;
    }

    /// <summary><paramref name="t"/>'s midnight when it is one, else the next midnight.</summary>
    private static DateTime CeilingDay(DateTime t) => t == t.Date ? t : t.Date.AddDays(1);

    /// <summary>
    /// The <paramref name="limit"/> query hashes with the most query_stats CPU at <paramref name="hoursUtc"/> inside [<paramref name="start"/>,
    /// <paramref name="end"/>) that hold a SQL Server CPU sample, most CPU first, ties to the smaller hash, ranked in one statement on the
    /// relation <see cref="ReadCeilingsAsync(NpgsqlDataSource, int, DateTime, DateTime, IReadOnlyList{DateTime}, int, int, CancellationToken)"/>
    /// reads for the query kind (#10535).
    /// </summary>
    public static Task<IReadOnlyList<PlanRiskCandidateCpu>> ReadPlanRiskCandidatesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyList<DateTime> hoursUtc, int limit,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default) =>
        ReadPlanRiskCandidatesAsync(
            postgres, serverId, start, end, hoursUtc, limit, commandTimeoutSeconds,
            async (source, ct) => (await ComposeStoreAvailability.GetRollupsAsync(source, ct)).Coverage, cancellationToken);

    /// <summary><see cref="ReadPlanRiskCandidatesAsync(NpgsqlDataSource, int, DateTime, DateTime, IReadOnlyList{DateTime}, int, int, CancellationToken)"/>
    /// routed on the coverage <paramref name="coverageOf"/> answers, as the ceilings read routes its query kind.</summary>
    internal static Task<IReadOnlyList<PlanRiskCandidateCpu>> ReadPlanRiskCandidatesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyList<DateTime> hoursUtc, int limit,
        int commandTimeoutSeconds, Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf,
        CancellationToken cancellationToken = default) =>
        ReadPlanRiskCandidatesAsync(postgres, serverId, start, end, hoursUtc, hoursHoldCpu: false, limit, commandTimeoutSeconds, coverageOf, cancellationToken);

    /// <summary><see cref="ReadPlanRiskCandidatesAsync(NpgsqlDataSource, int, DateTime, DateTime, IReadOnlyList{DateTime}, int, int, Func{NpgsqlDataSource, CancellationToken, ValueTask{RollupCoverage}}, CancellationToken)"/>
    /// over <paramref name="cpuHoursUtc"/>, the hours the caller's CPU read found holding a SQL Server CPU sample inside [start, end) by the
    /// ranking's own rules (#11048): the statement takes them as they are and does not read the raw CPU rows.</summary>
    internal static Task<IReadOnlyList<PlanRiskCandidateCpu>> ReadPlanRiskCandidatesOverCpuHoursAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyList<DateTime> cpuHoursUtc, int limit,
        int commandTimeoutSeconds, Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf,
        CancellationToken cancellationToken = default) =>
        ReadPlanRiskCandidatesAsync(postgres, serverId, start, end, cpuHoursUtc, hoursHoldCpu: true, limit, commandTimeoutSeconds, coverageOf, cancellationToken);

    private static async Task<IReadOnlyList<PlanRiskCandidateCpu>> ReadPlanRiskCandidatesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyList<DateTime> hoursUtc, bool hoursHoldCpu, int limit,
        int commandTimeoutSeconds, Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(coverageOf);
        ArgumentNullException.ThrowIfNull(hoursUtc);
        var hours = hoursUtc.Select(h => DateTime.SpecifyKind(CpuHeadroomEngine.HourOf(h), DateTimeKind.Unspecified)).Distinct().ToArray();
        var candidates = new List<PlanRiskCandidateCpu>();
        if (hours.Length == 0)
        {
            return candidates;
        }

        var coverage = await coverageOf(postgres, cancellationToken);
        var (relation, rollupFrom, rollupTo) = await QueryRouteAsync(
            postgres, coverage, TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIoHourlyView, start, end, commandTimeoutSeconds, cancellationToken);
        /* #11206: where the io hourly alone serves the whole hours and the io daily covers some of their days, the full days are read from
           the io daily, 24 times fewer rows, in $8 and $9. Any other route reads today's statement. */
        var days = relation is null ? null : PlanRiskDayRange(coverage, relation, rollupFrom, rollupTo);
        var sql = relation is null
            ? (hoursHoldCpu ? PlanRiskRankRawGivenHoursSql : PlanRiskRankRawSql)
            : days is null
                ? (hoursHoldCpu ? PlanRiskRankStitchedGivenHoursSql : PlanRiskRankStitchedSql).Replace(CeilingsRollupPlaceholder, relation, StringComparison.Ordinal)
                : (hoursHoldCpu ? PlanRiskRankStitchedDaysGivenHoursSql : PlanRiskRankStitchedDaysSql)
                    .Replace(CeilingsRollupPlaceholder, relation, StringComparison.Ordinal)
                    .Replace(PlanRiskDailyPlaceholder, "collect." + TimescaleSupport.QueryStatsIoDailyView + " AS d", StringComparison.Ordinal);
        await using var command = CeilingsCommand(postgres, sql, serverId, start, end, hours, Math.Max(limit, 0), commandTimeoutSeconds);
        if (relation is not null)
        {
            command.Parameters.AddWithValue(DateTime.SpecifyKind(rollupFrom, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(rollupTo, DateTimeKind.Unspecified));
        }

        if (days is { } dayRange)
        {
            command.Parameters.AddWithValue(dayRange.From);
            command.Parameters.AddWithValue(dayRange.To);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            candidates.Add(new PlanRiskCandidateCpu(
                reader.GetString(0), reader.GetDouble(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.GetInt32(3), reader.GetBoolean(4)));
        }

        return candidates;
    }
}
