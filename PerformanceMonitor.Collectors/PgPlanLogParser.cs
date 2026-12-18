/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Turns <c>auto_explain</c>'s log output into stored plan rows: extract, redact, hash (#2538).
///
/// <para><b>Why this is its own type rather than living in the collector.</b> There are two ways a plan
/// reaches this product and there will not be a third: <c>pg_read_file</c> against a self-hosted server's
/// log, and the RDS <c>DownloadDBLogFilePortion</c> API for managed PostgreSQL, which has no filesystem to
/// read. Those are different transports for identical text.</para>
///
/// <para><b>The redaction MUST NOT be duplicated across them.</b> Every other divergence in this codebase
/// has cost a wrong number; this one would cost a customer's data. One implementation, two callers, and a
/// test suite that does not care which transport is asking.</para>
///
/// <para><b>What redaction does, and the asymmetry that matters.</b> <c>Query Text</c> is removed outright —
/// <c>auto_explain</c> emits the statement verbatim and <c>log_parameter_max_length = 0</c> does not
/// suppress it, because that setting covers bind parameters only. The root-level <c>Query Parameters</c>
/// (PostgreSQL 16 and later write every bind value there unless that setting is 0) is removed the same way,
/// before the hash is taken, so a value neither reaches the store nor splits one plan shape into one hash
/// per parameter value (#5103). Quoted literals are then stripped from
/// EVERY remaining string, which is safe because relation and alias names are not quoted, and a name
/// PostgreSQL does quote is read as one token, so an apostrophe inside it opens no literal. Bare numbers are
/// stripped only inside condition fields: a blanket numeric strip would rewrite a relation genuinely named
/// <c>transactionitems1</c> into <c>transactionitems?</c>, destroying identity to hide a value that was
/// never there.</para>
///
/// <para><b>The hash covers the plan's SHAPE, not its estimates (#5114).</b> The stored JSON keeps everything
/// <c>auto_explain</c> wrote, but the hash is taken over a projection of it: costs, row and width estimates,
/// every <c>log_analyze</c> counter (WAL, index searches), any <c>Estimated *</c> key, buffer and I/O figures, <c>Settings</c>, <c>JIT</c>, timings and the number of
/// workers planned are dropped, because they drift between captures of one plan (statistics refresh, cache state,
/// a setting) and would read as a plan change. What stays is the tree: node types, join order and method, relations,
/// indexes, scan direction, parallel awareness and every condition and key field. The projection is a DENYLIST, so a
/// key this parser has never seen stays in the hash and over-splits, which is the safe direction: an allowlist would
/// silently merge a real difference it did not know about.</para>
/// </summary>
public static class PgPlanLogParser
{
    /// <param name="PlanHash">Of the REDACTED plan's SHAPE, so one shape recurs to one hash whatever values it ran
    /// with and whatever its estimates were: costs, row estimates, runtime counters, buffers, <c>Settings</c> and
    /// <c>JIT</c> are not hashed (#5114), and <paramref name="PlanJson"/> keeps them. Hashing the raw text would defeat
    /// grouping exactly where it matters most. A plan with none of those fields hashes as it did before #5114.</param>
    public readonly record struct ParsedPlan(
        long QueryId,
        double DurationMs,
        string PlanHash,
        int NodeCount,
        string? TopNodeType,
        string PlanJson);

    /* The log line prefix carries the query id via %Q, which is the ONLY place auto_explain exposes it -
       the plan JSON has no identifier of its own even with compute_query_id on. The JSON block follows,
       tab-indented, which is what makes it recognisable as a unit rather than needing a brace counter.

       A space OR a colon after the bracketed pid, because the character there belongs to log_line_prefix
       and not to auto_explain. PostgreSQL's own default spells '%m [%p] ' and puts a space; the system
       default on a managed parameter group spells '%t:%r:%u@%d:[%p]:' and puts its own ':' there, so
       adding the %Q this parser requires gives '%t:%r:%u@%d:[%p]:%Q ' and the line reads `]:<id> LOG:`.

       ANCHORED to the start of a genuine log line, and the timestamp is REQUIRED, not decorative (#4008).
       The pre-fix pattern looked for '[digits] digits LOG:  duration: ... plan:' ANYWHERE in the tail, so
       a statement's own author could plant that text inside their SQL - the STATEMENT: companion PostgreSQL
       echoes back after a syntax error reads it back verbatim, tab-indented continuation lines and all, and
       the forger picks the query id and duration that lands on somebody else's history. Requiring a real
       '\d{4}-\d\d-\d\d ...' timestamp at '^' (RegexOptions.Multiline) closes that: forged text is never the
       first character of a raw physical line, because every real line starts with a log_line_prefix and
       every continuation starts with a tab, and .NET's Multiline '^' only matches right after '\n' or at
       the very start of the buffer.

       The managed family's gap before the pid bracket is '[^\[\n]*', NOT the lazy '[^\n]*?' the assembler
       uses for the analogous gap elsewhere. That distinction is load-bearing: with a lazy dot-star, a line
       carrying a REAL bracket followed later by a FORGED one (the STATEMENT echo again, now under a
       colon-prefixed target) fails to match at the real bracket - '[ :]digit LOG:' does not follow it - and
       backtracking then EXPANDS the lazy gap past the real bracket to reach the forged one, which does
       satisfy the rest of the pattern. Excluding '[' from the gap's character class makes the first
       bracket the only one reachable: the class cannot consume '[' at all, so there is nothing to
       backtrack into that would ever reach a later one. Proven by re-adding the lazy form and watching
       PgPlanLogParserTests.AForgedHeaderBehindARealColonPrefixedBracket_StillYieldsNoPlan fail.

       The one bracket the gap may pass is the exact text '[local]': %r and %h render it for a Unix-socket
       session, so '%t:%r:%u@%d:[%p]:%Q ' writes 'UTC:[local]:u@d:[81]:123 LOG:' there. It is not '[digits]', so
       the gap still cannot consume the real pid bracket and a forged '[1] 424242 LOG:' later in the line stays
       unreachable (PgPlanLogParserTests covers the forged-bracket case that carries '[local]').

       PgPlanCaptureCollector.PlanBlockPatternSql is this same pattern spelled for SQL (#7182), for the
       pg_read_file route: both families, the same character classes, so the two routes read the same
       prefixes and the readiness rule can be one rule for both.

       Under log_error_verbosity = verbose the severity is followed by the SQLSTATE and ': ' ('LOG:  00000: ').
       auto_explain writes at LOG, whose SQLSTATE is always 00000, so the optional token is that fixed literal
       and nothing wider (#12065): it adds no gap, and the line-start, timestamp and pid-bracket rules above
       apply to a line that carries it exactly as to one that does not. */
    /* Every pattern in this type runs under this match bound (the same one PgSettingRedactor.TimeBoundPattern
       carries on the fingerprint pair below). A match that runs out of time withholds what it was reading:
       FromBlock skips that one plan, Extract stops with the plans it has already taken. */
    private static readonly TimeSpan s_matchTimeout = TimeSpan.FromSeconds(1);

    private static readonly Regex s_planBlock = new(
        @"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)? "
        + @"(?:[^ \[\n]+ (?:[^\[\n]|\[local\])*\[\d+\]|[^ :\n]+:(?:[^\[\n]|\[local\])*\[\d+\])"
        + @"[ :](-?\d+) LOG:  (?:00000: )?duration: ([0-9.]+) ms  plan:\s*\n((?:\t[^\n]*\n)+)",
        RegexOptions.Compiled | RegexOptions.Multiline,
        s_matchTimeout);

    /* Every log_line_prefix escape (%-something), used to find the FIRST one after %p — the escape that
       actually renders the token this parser's (-?\d+) group captured (#4501). */
    private static readonly Regex s_anyEscapeToken = new("%.", RegexOptions.Compiled, s_matchTimeout);

    /// <summary>
    /// Whether the all-digit token <see cref="s_planBlock"/> captures right after the bracketed pid is a
    /// real <c>%Q</c> query id, decided from the target's own <paramref name="logLinePrefix"/> (#4501).
    ///
    /// <para><b>The bug this closes.</b> The captured digits are the text <c>log_line_prefix</c> renders in
    /// that position, whatever escape put it there. Under the v17 managed default
    /// <c>'%m [%p] %a '</c> that escape is <c>%a</c> — <c>application_name</c> — and an ALL-DIGIT
    /// application name (a connection pooler that names sessions by worker number, for one) reads as a
    /// plausible query id and joins the plan to whatever statement happens to own that id in
    /// <c>pg_statement_stats</c>, which is wrong attribution rather than an obviously-bad one.</para>
    ///
    /// <para>True only when the escape immediately after <c>%p</c> — skipping any literal separator text,
    /// the same way it renders on the wire — is <c>%Q</c> itself. False for every other escape in that
    /// position, including the three client-controlled fields <see cref="PgLogEntryAssembler.ForgeryCheckFor"/>
    /// already treats as forgeable (<c>%a</c>/<c>%u</c>/<c>%d</c>), and for a prefix with no <c>%p</c> at
    /// all (nothing here can reason about a position that does not exist). A null prefix (not collected)
    /// returns true, keeping this parser's pre-#4501 behaviour: read the token as the query id
    /// unconditionally.</para>
    /// </summary>
    internal static bool PrefixCarriesQueryIdAfterPid(string? logLinePrefix)
    {
        if (logLinePrefix is null)
        {
            return true;
        }

        var pidIndex = logLinePrefix.IndexOf("%p", StringComparison.Ordinal);

        if (pidIndex < 0)
        {
            return false;
        }

        var afterPid = logLinePrefix[(pidIndex + 2)..];

        try
        {
            var nextEscape = s_anyEscapeToken.Match(afterPid);

            return nextEscape.Success && string.Equals(nextEscape.Value, "%Q", StringComparison.Ordinal);
        }
        catch (RegexMatchTimeoutException)
        {
            // Not read to its end: the captured token is not taken as a query id.
            return false;
        }
    }

    /* Condition fields, where a bare number is a VALUE rather than part of a name. Enumerated rather than
       inferred: wrong in the safe direction leaves a number in a filter, wrong the other way rewrites an
       object's name. */
    private static readonly HashSet<string> s_conditionFields = new(StringComparer.Ordinal)
    {
        "Filter", "Index Cond", "Recheck Cond", "Join Filter", "Hash Cond", "Merge Cond",
        "TID Cond", "One-Time Filter", "Cache Key", "Function Call", "Output", "Group Key",
        "Sort Key", "Presorted Key", "Hash Key", "Conflict Filter", "Repeatable Seed", "Run Condition", "Order By", "Table Function Call",
    };

    /* INTERNAL rather than private, and that is the sharing mechanism (#3601): PgLogTextRedactor applies
       these same two instances to the statement the log-event pipeline fingerprints (#3944 left its prose
       unmasked). The redaction MUST NOT
       be duplicated across the plan route and the log-event route any more than across the two plan
       transports — a second spelling of the literal pattern is the one that eventually disagrees, and the
       cost of that disagreement is a customer's data. */
    internal static readonly PgSettingRedactor.TimeBoundPattern s_quotedLiteral =
        new("'(?:[^']|'')*'", RegexOptions.Compiled, TimeSpan.FromSeconds(1));

    /* Bare numbers NOT glued to an identifier character, so 'transactionitems1' survives and '(id > 100)'
       does not. */
    internal static readonly PgSettingRedactor.TimeBoundPattern s_bareNumber = new(
        @"(?<![A-Za-z0-9_])\d+(?:\.\d+)?(?![A-Za-z0-9_])", RegexOptions.Compiled, TimeSpan.FromSeconds(1));

    /// <summary>
    /// Every plan in a raw slab of server log. Used by the transport that receives log TEXT — the RDS API —
    /// where no SQL ran to pick the blocks out first.
    ///
    /// <para>Blocks that will not parse are skipped rather than reported. Both transports read a bounded
    /// window, so a block cut in half at the edge is an ordinary consequence of not reading the whole file
    /// and not a fault worth surfacing every cycle.</para>
    ///
    /// <para><b>Skipping it is only free where the next read overlaps, and on the self-hosted route at the
    /// default cadence it often does not.</b> <see cref="PgPlanCaptureCollector"/> reads a fixed 4 MB tail
    /// hourly, so the windows touch only while the log grows by under 4 MB an hour — roughly 1.2 KB/s.
    /// Past that the gap between two reads is never read at all, and the plans in it are lost rather than
    /// deferred. <see cref="PgDeadlockLogParser"/> carries the arithmetic and the transport split; the
    /// short version is that the RDS log API keeps a resume marker and so never re-reads a window, which
    /// means a block it cuts is lost unless the caller carries it: <see cref="UnfinishedTailStart"/> finds the block to
    /// hold for the next portion (#7186). The <c>pg_read_file</c> tail has no marker and has the gap described
    /// above.</para>
    ///
    /// <para><paramref name="logLinePrefix"/> (#4501) is the target's own collected <c>log_line_prefix</c>:
    /// the all-digit token this parser's block regex captures right after the pid is trusted as the real
    /// <c>%Q</c> query id only when <see cref="PrefixCarriesQueryIdAfterPid"/> says that escape is what
    /// actually renders there. A prefix that puts a client-controlled field there instead (<c>%a</c> under
    /// the v17 managed default, or <c>%u</c>/<c>%d</c>) attaches NO query id — an all-digit application
    /// name is not this statement's identity — and a null prefix (not collected) keeps this parser's
    /// pre-#4501 behaviour of reading the token unconditionally.</para>
    /// </summary>
    public static List<ParsedPlan> Extract(string? logBody, string? logLinePrefix = null)
    {
        var plans = new List<ParsedPlan>();

        if (string.IsNullOrEmpty(logBody))
        {
            return plans;
        }

        var trustQueryId = PrefixCarriesQueryIdAfterPid(logLinePrefix);

        try
        {
            ExtractInto(plans, logBody, trustQueryId);
        }
        catch (RegexMatchTimeoutException)
        {
            // The rest of the body is not read: the plans taken so far stand, and nothing unread is stored.
        }

        return plans;
    }

    /* The header line alone, the first half of s_planBlock: used to find the last plan the end of a read can
       have cut. */
    private static readonly Regex s_planHeader = new(
        @"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)? "
        + @"(?:[^ \[\n]+ (?:[^\[\n]|\[local\])*\[\d+\]|[^ :\n]+:(?:[^\[\n]|\[local\])*\[\d+\])"
        + @"[ :](-?\d+) LOG:  (?:00000: )?duration: ([0-9.]+) ms  plan:[ \t\r]*$",
        RegexOptions.Compiled | RegexOptions.Multiline,
        s_matchTimeout);

    /// <summary>
    /// Where the plan that a slab of log text ends inside begins, or -1 when it does not end inside one (#7186). The
    /// RDS log API is consume-once, so a plan the end of a portion cuts is never offered again: <c>RdsPlanIngestor</c>
    /// holds the text from this index and prepends it to the next portion, so the plan is parsed once, whole.
    ///
    /// <para>Unfinished is: the last plan header followed by tab-indented lines that run to the end of the text without
    /// forming a JSON document yet (the last line cut short, or the closing brace not arrived), or a last line with no
    /// newline, whatever it starts with, which may be a header cut anywhere, even inside its date. A plan that other lines follow, or one
    /// whose JSON is complete, is not.</para>
    /// </summary>
    public static int UnfinishedTailStart(string? logBody)
    {
        if (string.IsNullOrEmpty(logBody))
        {
            return -1;
        }

        var start = -1;

        try
        {
            Match? header = null;

            foreach (Match match in s_planHeader.Matches(logBody))
            {
                header = match;
            }

            if (header is not null)
            {
                var blockStart = header.Index + header.Length;

                if (blockStart < logBody.Length && logBody[blockStart] == '\n')
                {
                    blockStart++;
                }

                start = BlockIsUnfinished(logBody, blockStart) ? header.Index : -1;
            }

            if (logBody[^1] != '\n')
            {
                var lastLine = logBody.LastIndexOf('\n') + 1;

                if (start < 0 || lastLine < start)
                {
                    start = lastLine;
                }
            }
        }
        catch (RegexMatchTimeoutException)
        {
            // Not read to its end: nothing is held, and the text is parsed as it is.
            return -1;
        }

        return start;
    }

    /* The tab-indented lines from blockStart to the end of the text, and whether they are still arriving. */
    private static bool BlockIsUnfinished(string logBody, int blockStart)
    {
        var pos = blockStart;

        while (pos < logBody.Length && logBody[pos] == '\t')
        {
            var newline = logBody.IndexOf('\n', pos);

            if (newline < 0)
            {
                return true;
            }

            pos = newline + 1;
        }

        if (pos < logBody.Length)
        {
            return false;
        }

        var block = logBody[blockStart..].Replace("\t", string.Empty);

        if (string.IsNullOrWhiteSpace(block))
        {
            /* The header with nothing under it yet. */
            return true;
        }

        try
        {
            JsonNode.Parse(block);
            return false;
        }
        catch (JsonException)
        {
            return true;
        }
    }

    private static void ExtractInto(List<ParsedPlan> plans, string logBody, bool trustQueryId)
    {
        foreach (Match match in s_planBlock.Matches(logBody))
        {
            if (!long.TryParse(match.Groups[1].Value, out var capturedQueryId)
                || !double.TryParse(match.Groups[2].Value,
                       System.Globalization.NumberStyles.Float,
                       System.Globalization.CultureInfo.InvariantCulture,
                       out var durationMs))
            {
                continue;
            }

            var queryId = trustQueryId ? capturedQueryId : 0;

            var parsed = FromBlock(queryId, durationMs, match.Groups[3].Value.Replace("\t", string.Empty));

            if (parsed is not null)
            {
                plans.Add(parsed.Value);
            }
        }
    }

    /// <summary>
    /// One already-isolated plan block. Used by the transport whose SQL already split the log — the
    /// <c>pg_read_file</c> path, where <c>regexp_matches</c> did the extraction server-side so the whole log
    /// never crosses the wire.
    /// </summary>
    public static ParsedPlan? FromBlock(long queryId, double durationMs, string? planJson)
    {
        if (string.IsNullOrWhiteSpace(planJson))
        {
            return null;
        }

        JsonNode? parsed;

        try
        {
            parsed = JsonNode.Parse(planJson);
        }
        catch (JsonException)
        {
            return null;
        }

        if (parsed is not JsonObject root || root["Plan"] is not JsonObject plan)
        {
            return null;
        }

        /* Removed BEFORE anything else touches the tree, so no later step can carry it by accident. Query
           Parameters is the bind values (PostgreSQL 16+, auto_explain.log_parameter_max_length != 0); left in,
           it would store them and make PlanHash differ per value (#5103). #5114 extends the same rule from bind
           values to estimates: the hash below is taken over the plan's shape, never its numbers. */
        root.Remove("Query Text");
        root.Remove("Query Parameters");

        try
        {
            Redact(plan);
        }
        catch (RegexMatchTimeoutException)
        {
            /* The masking ran out of time on this plan's text: the plan is skipped, the way a block the tail
               read cut in half is, so no unmasked text is stored and the caller's other plans still map. */
            return null;
        }

        var json = root.ToJsonString();

        return new ParsedPlan(
            QueryId: queryId,
            DurationMs: durationMs,
            PlanHash: ShapeHash(root),
            NodeCount: CountNodes(plan),
            TopNodeType: plan["Node Type"]?.GetValue<string>(),
            PlanJson: json);
    }

    /// <summary>Strips values from a plan tree in place. See the type header for the asymmetry.</summary>
    internal static void Redact(JsonObject node)
    {
        foreach (var property in node.ToList())
        {
            switch (property.Value)
            {
                case JsonObject child:
                    Redact(child);
                    break;

                case JsonArray array:
                    foreach (var element in array)
                    {
                        if (element is JsonObject arrayChild)
                        {
                            Redact(arrayChild);
                        }
                    }

                    /* Arrays of STRINGS carry values too — Output and the key lists are arrays. */
                    for (var i = 0; i < array.Count; i++)
                    {
                        if (array[i] is JsonValue value && value.TryGetValue<string>(out var text))
                        {
                            array[i] = JsonValue.Create(Scrub(text, property.Key));
                        }
                    }

                    break;

                case JsonValue value when value.TryGetValue<string>(out var text):
                    node[property.Key] = JsonValue.Create(Scrub(text, property.Key));
                    break;
            }
        }
    }

    /* The STORED plan text's own literal pattern, and not the fingerprint pair above. A quoted identifier is
       a token of its own here: PostgreSQL deparses a name that needs quoting with its quotes, and one holding
       an apostrophe ("owner's count", "c'") read by the literal pattern alone opens a literal that closes at
       the next real quote, which leaves the literal after it standing in the stored text. Each quote kind
       doubles its own quote to embed it, so neither alternative can run past its closing quote. The fingerprint
       pattern is left as it is, for the statement fingerprint the log-event pipeline takes. This one runs BEFORE
       ShapeHash, which is taken over the redacted root: so it decides what the stored text keeps AND what the plan
       hash reads. The hash of a plan whose text held a quoted name with an apostrophe in it, or a literal the
       fingerprint pattern left standing, therefore changes once, when the plan is next parsed; every other plan
       keeps its hash. The hash is never taken over a raw value. */
    internal static readonly PgSettingRedactor.TimeBoundPattern s_storedPlanLiteral = new(
        @"""(?:[^""]|"""")*""|'(?:[^']|'')*'", RegexOptions.Compiled, TimeSpan.FromSeconds(1));

    private static string Scrub(string text, string fieldName)
    {
        var scrubbed = s_storedPlanLiteral.Replace(text, static m => m.Value[0] == '"' ? m.Value : "'?'");

        if (s_conditionFields.Contains(fieldName))
        {
            scrubbed = s_bareNumber.Replace(scrubbed, "?");
        }

        return scrubbed;
    }

    private static int CountNodes(JsonObject plan)
    {
        var count = 1;

        if (plan["Plans"] is JsonArray children)
        {
            foreach (var child in children)
            {
                if (child is JsonObject childPlan)
                {
                    count += CountNodes(childPlan);
                }
            }
        }

        return count;
    }

    /* Keys that sit beside "Plan" at the root and say how one execution went, not what the plan is. */
    private static readonly HashSet<string> s_rootVolatile = new(StringComparer.Ordinal)
    {
        "Settings", "JIT", "Planning Time", "Execution Time", "Planning", "Triggers",
    };

    /* Keys on a plan node that are an estimate, a runtime counter, a buffer figure or a degree the planner derives
       from estimates. The pattern families in IsVolatileNodeKey cover the rest (Actual *, Estimated *, Rows Removed by *,
       * Blocks, * I/O *, WAL *). Anything NOT listed or matched stays in the hash: unknown means shape. */
    private static readonly HashSet<string> s_nodeVolatile = new(StringComparer.Ordinal)
    {
        "Startup Cost", "Total Cost", "Plan Rows", "Plan Width", "Planned Partitions",
        "Heap Fetches", "Exact Heap Blocks", "Lossy Heap Blocks",
        "Sort Method", "Sort Space Used", "Sort Space Type", "Peak Memory Usage",
        "Hash Buckets", "Original Hash Buckets", "Hash Batches", "Original Hash Batches", "Disk Usage", "HashAgg Batches",
        "Workers Planned", "Workers Launched", "Workers",
        "Cache Hits", "Cache Misses", "Cache Evictions", "Cache Overflows",
        "Full-sort Groups", "Pre-sorted Groups",
        "Storage", "Maximum Storage",
        "Tuples Inserted", "Conflicting Tuples",
        "Index Searches",
        "Subplans Removed",
    };

    /// <summary>True for a plan-node key that is not part of the plan's shape (#5114).</summary>
    internal static bool IsVolatileNodeKey(string key) =>
        s_nodeVolatile.Contains(key)
        || key.StartsWith("Actual ", StringComparison.Ordinal)
        || key.StartsWith("Estimated ", StringComparison.Ordinal)
        || key.StartsWith("WAL ", StringComparison.Ordinal)
        || key.StartsWith("Rows Removed by ", StringComparison.Ordinal)
        || key.EndsWith(" Blocks", StringComparison.Ordinal)
        || key.Contains("I/O ", StringComparison.Ordinal);

    /// <summary>Removes the volatile keys from a plan node and every node beneath it, in place. InitPlan and SubPlan
    /// children live in <c>Plans</c> too, and the array order is kept: it is the join order.</summary>
    internal static void ProjectShape(JsonObject node)
    {
        foreach (var property in node.ToList())
        {
            if (IsVolatileNodeKey(property.Key))
            {
                node.Remove(property.Key);
            }
        }

        if (node["Plans"] is JsonArray children)
        {
            foreach (var child in children)
            {
                if (child is JsonObject childNode)
                {
                    ProjectShape(childNode);
                }
            }
        }
    }

    /// <summary>The hash of a REDACTED root's shape. Works on a clone, so the root (and the JSON stored from it) keeps
    /// every estimate. 32 uppercase hex characters, as before.</summary>
    internal static string ShapeHash(JsonObject redactedRoot)
    {
        var clone = (JsonObject)redactedRoot.DeepClone();
        foreach (var key in s_rootVolatile)
        {
            clone.Remove(key);
        }

        if (clone["Plan"] is JsonObject plan)
        {
            ProjectShape(plan);
        }

        return Hash(clone.ToJsonString());
    }

    private static string Hash(string json)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(json));
        return Convert.ToHexString(bytes, 0, 16);
    }
}
