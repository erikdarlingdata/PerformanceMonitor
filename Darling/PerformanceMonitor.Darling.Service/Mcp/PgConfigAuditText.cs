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

namespace PerformanceMonitor.Darling.Service.Mcp;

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
        "Not applicable on Aurora PostgreSQL: the storage layer owns checkpointing, so this value is what the parameter group holds rather than a schedule the engine keeps, read write pressure through get_pg_io_stats and the instance CPU and wait findings instead.";

    /// <param name="fact">The scored fact.</param>
    /// <param name="setting">The setting name the row shows.</param>
    /// <param name="currentValue">The value as the row shows it.</param>
    /// <param name="advice">The composed advice, or null when no block exists for the key.</param>
    /// <param name="notApplicable">The row's status is not_applicable.</param>
    /// <param name="isAuroraCheckpointTimeout">The row is checkpoint_timeout on an Aurora target.</param>
    public static string Compose(
        Fact fact, string setting, string currentValue, AdviceBlock? advice, bool notApplicable, bool isAuroraCheckpointTimeout, bool hasSuggestion = false)
    {
        ArgumentNullException.ThrowIfNull(fact);

        string text;
        if (advice is null)
        {
            /* No key reaches here at severity > 0 today (the three connection settings, which have no block, score 0).
               A future key added without an advice arm says so rather than render an empty sentence. */
            text = fact.Severity > 0
                ? $"{Plain(fact, setting, currentValue)} No advice is composed for this setting yet, and get_analysis_facts carries the fact and its metadata."
                : Plain(fact, setting, currentValue);
        }
        else if (fact.Severity > 0 || notApplicable || hasSuggestion || s_contextKeys.Contains(fact.Key))
        {
            text = Join(advice.Headline, DropRestatedLead(advice.Headline, advice.Remediation));
        }
        else
        {
            text = Plain(fact, setting, currentValue);
        }

        return isAuroraCheckpointTimeout ? Join(text, AuroraCheckpointSentence) : text;
    }

    /// <summary>The setting and its value in plain words: no advice, nothing written for a fired check.</summary>
    private static string Plain(Fact fact, string setting, string currentValue) => fact.Key switch
    {
        PgTargetFactKeys.ConfigStatStatementsEviction => $"pg_stat_statements evicted entries in {currentValue}.",
        PgTargetFactKeys.ConfigMemoryOvercommit => $"The configured worst case ({setting}) is {currentValue}.",
        _ => $"{setting} is {currentValue}.",
    };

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
