/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// The <c>recommendation</c> sentence of one PostgreSQL <c>audit_config</c> row (#7447). Most advice blocks are written for a fact that fired,
/// so beside a healthy value they state something false. A severity 0 row says what the setting is and carries no advice, except the context keys.
/// </summary>
internal static class PgConfigAuditText
{
    /// <summary>The keys whose advice block describes the setting rather than a fault, so it reads the same at any value.</summary>
    private static readonly HashSet<string> s_contextKeys = new(StringComparer.Ordinal)
    {
        PgTargetFactKeys.ConfigCheckpointTimeout,
        PgTargetFactKeys.ConfigWalCompression,
        PgTargetFactKeys.ConfigWorkMem,
    };

    private const string AuroraCheckpointSentence =
        "Not applicable on Aurora PostgreSQL: the storage layer owns checkpointing, so the engine does not keep this schedule, and the parameter group does not offer the setting. Read write pressure through get_pg_io_stats and the instance CPU and wait findings instead.";

    /// <summary>The row of a setting that the monitoring login or its database overrides (#13465).</summary>
    public static string HiddenByLogin(Fact fact)
    {
        ArgumentNullException.ThrowIfNull(fact);
        var login = fact.Metadata.GetValueOrDefault("set_for_login") > 0;
        var database = fact.Metadata.GetValueOrDefault("set_for_database") > 0;
        var owner = login && database ? "the monitoring login in its database" : login ? "the monitoring login" : "the database the monitoring login connects to";
        return $"The server's own {fact.ObjectName} is hidden by a setting of {owner}, so it is not graded. "
            + "ALTER ROLE ... RESET or ALTER DATABASE ... RESET removes that setting, and the next snapshot then shows the server's value.";
    }

    /// <param name="fact">The scored fact.</param>
    /// <param name="setting">The setting name the row shows.</param>
    /// <param name="currentValue">The value as the row shows it.</param>
    /// <param name="advice">The composed advice, or null when no block exists for the key.</param>
    /// <param name="notApplicable">The row's status is not_applicable.</param>
    /// <param name="hasSuggestion">The row has a suggested value, or a reason that blocks one.</param>
    public static string Compose(
        Fact fact, string setting, string currentValue, AdviceBlock? advice, bool notApplicable, bool hasSuggestion = false)
    {
        ArgumentNullException.ThrowIfNull(fact);

        if (advice is null)
        {
            /* No key reaches here at severity > 0 today (the three connection settings, which have no block, score 0).
               A future key added without an advice arm says so rather than render an empty sentence. */
            return fact.Severity > 0
                ? $"{Plain(fact, setting, currentValue)} No advice is composed for this setting yet, and get_analysis_facts carries the fact and its metadata."
                : Plain(fact, setting, currentValue);
        }

        if (fact.Severity > 0 || notApplicable || hasSuggestion || s_contextKeys.Contains(fact.Key))
        {
            return Join(advice.Headline, DropRestatedLead(advice.Headline, advice.Remediation));
        }

        return Plain(fact, setting, currentValue);
    }

    /// <summary>The whole text of a row whose setting Aurora's storage owns or its parameter group sizes, because the general tuning advice does not fit there
    /// (#13183). Null for every other row.</summary>
    public static string? AuroraSentence(string factKey, bool isAurora, bool notApplicable) => factKey switch
    {
        PgTargetFactKeys.ConfigCheckpointTimeout when notApplicable => AuroraCheckpointSentence,
        PgTargetFactKeys.ConfigSharedBuffers when notApplicable =>
            "Aurora sets this from the instance's memory, unless the parameter group holds a fixed value. Aurora Serverless ignores a fixed value.",
        PgTargetFactKeys.ConfigWalCompression when isAurora =>
            "Aurora's storage layer owns full-page writes, the part of the WAL that this setting compresses. Nothing to change.",
        _ => null,
    };

    /// <summary>The setting and its value in plain words: no advice, nothing written for a fired check.</summary>
    private static string Plain(Fact fact, string setting, string currentValue) => fact.Key switch
    {
        PgTargetFactKeys.ConfigStatStatementsEviction => $"pg_stat_statements evicted entries in {currentValue}.",
        PgTargetFactKeys.ConfigMemoryOvercommit => MemoryWorstCase(fact, currentValue),
        _ => $"{setting} is {currentValue}.",
    };

    /// <summary>The memory row by its basis (#13183): the graded ratio is the one at the most sessions seen, or the one at max_connections when
    /// no session count was sampled. A fact without the basis key does not say which.</summary>
    private static string MemoryWorstCase(Fact fact, string currentValue)
    {
        if (!fact.Metadata.TryGetValue(PgTargetScorer.MemoryOvercommitBasisKey, out var basis))
            return $"The worst-case memory use is {currentValue}.";

        /* The parts of the sum. Autovacuum and WAL buffers add the same bytes at both bases, and nothing when the snapshot lacks them. */
        var parts = "shared_buffers, plus work_mem for each session and its parallel workers"
            + (fact.Metadata.GetValueOrDefault(PgTargetScorer.MemoryAutovacuumTermBytesKey) > 0 ? ", plus autovacuum memory" : string.Empty)
            + (fact.Metadata.GetValueOrDefault(PgTargetScorer.MemoryWalBuffersBytesKey) > 0 ? ", plus wal_buffers" : string.Empty);
        if (basis <= 0)
            return $"The configured worst case, with max_connections sessions, is {currentValue}. It adds up {parts}.";

        var atMaxConnections = fact.Metadata.TryGetValue(PgTargetScorer.MemoryConfiguredOvercommitRatioKey, out var configured)
            ? $" At max_connections it could reach {PgConfigAuditRows.HostMemoryRatio(configured)}."
            : string.Empty;
        return $"At the most sessions seen, memory use could reach {currentValue}.{atMaxConnections} This adds up {parts}.";
    }

    /// <summary>Drops a remediation's opening that repeats the headline's own "name is value" (#7670): a bare restatement goes whole,
    /// a longer one loses the "name is value, " part. An opening with a semicolon before its first comma is kept.</summary>
    internal static string DropRestatedLead(string headline, string remediation)
    {
        var at = headline.IndexOf(" is ", StringComparison.Ordinal);
        if (at <= 0)
            return remediation;
        var lead = headline[..(at + 4)];
        var body = remediation.TrimStart();
        if (!body.StartsWith(lead, StringComparison.Ordinal))
            return remediation;
        var end = body.IndexOf(". ", StringComparison.Ordinal);
        var comma = body.IndexOf(", ", StringComparison.Ordinal);
        if (comma > 0 && (end < 0 || comma < end) && body.AsSpan(0, comma).IndexOf(';') < 0)
        {
            var rest = body[(comma + 2)..];
            return rest.Length == 0 ? remediation : char.ToUpperInvariant(rest[0]) + rest[1..];
        }
        if (end < 0 || body.AsSpan(0, end).IndexOfAny(',', ';') >= 0)
            return remediation;
        return body[(end + 2)..];
    }

    /// <summary>Two sentences with exactly one space between them, and a full stop on the first only when it has no
    /// sentence-ending mark already.</summary>
    internal static string Join(string first, string second)
    {
        var head = first.TrimEnd();
        if (head.Length == 0)
            return second.Trim();
        if (head[^1] is not ('.' or '!' or '?'))
            head += ".";
        var tail = second.Trim();
        return tail.Length == 0 ? head : head + " " + tail;
    }
}
