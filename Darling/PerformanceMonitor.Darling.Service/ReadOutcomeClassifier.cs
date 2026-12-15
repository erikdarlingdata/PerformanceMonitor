/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Classifies a finished read into a <see cref="ReadOutcome"/> (#4442 scope 2), reusing
/// <see cref="CollectorFaultCancelOrigin"/>'s own SQLSTATE-plus-wording rule rather than re-deriving it: a
/// 57014 whose message names the store's own <c>statement_timeout</c> is <see cref="ReadOutcome.Timeout"/>,
/// any OTHER 57014 (an external <c>pg_cancel_backend()</c>, or the wording unproven) is
/// <see cref="ReadOutcome.Cancelled"/> — a user/operator cancel, not our own store's ceiling — a 53400
/// <c>configuration_limit_exceeded</c> (#4605, the viewer/mcp role's <c>temp_file_limit</c> refusing a read's
/// on-disk spill) is <see cref="ReadOutcome.Limit"/> — the store refusing the read on purpose, a distinct
/// answer from a wall-clock cancel — and the caller's own token going away is <see
/// cref="ReadOutcome.Cancelled"/> whatever the exception looked like, since that is not a store answer at
/// all.
/// </summary>
public static class ReadOutcomeClassifier
{
    /// <summary>The SQLSTATE PostgreSQL raises when a role's <c>temp_file_limit</c> is exceeded
    /// (<c>configuration_limit_exceeded</c>, #4605) — "temporary file size exceeds temp_file_limit".</summary>
    internal const string ConfigurationLimitExceeded = ComposePanelRunner.ConfigurationLimitExceededSqlState;

    /// <summary>The caller's own token already carries the cancellation — the request left, or an operator's
    /// explicit cancel. Checked FIRST: a request whose own token fired is <see cref="ReadOutcome.Cancelled"/>
    /// no matter what exception shape follows, since the caller is why it stopped, not the store.</summary>
    public static ReadOutcome Classify(Exception exception, CancellationToken requestToken)
    {
        if (requestToken.IsCancellationRequested)
        {
            return ReadOutcome.Cancelled;
        }

        if (exception is PostgresException { SqlState: ConfigurationLimitExceeded })
        {
            return ReadOutcome.Limit;
        }

        if (exception is PostgresException { SqlState: CollectorFaultCancelOrigin.QueryCanceled } postgres)
        {
            var origin = CollectorFaultCancelOrigin.For(postgres);
            return origin.Source == PostgresCancelSource.TargetStatementTimeout
                ? ReadOutcome.Timeout
                : ReadOutcome.Cancelled;
        }

        /* #8570: the driver's own command timeout (30 s) fires before the role's statement_timeout (60 s), so a read held that long
           arrives as the driver's TimeoutException with no SQLSTATE: a timeout the store never reported, not an error. The same two
           shapes the web's 503 mapping takes (DarlingWebFailureLog.IsStatementTimeout): a bare TimeoutException, or an NpgsqlException
           wrapping one. A TimeoutException inside any other wrapper (an HttpClient TaskCanceledException) is not a store timeout. */
        if (Hosting.DarlingWebFailureLog.IsStatementTimeout(exception))
        {
            return ReadOutcome.Timeout;
        }

        return ReadOutcome.Error;
    }

    /// <summary>The web path's twin: <see cref="Classify(Exception, CancellationToken)"/> applied to a
    /// TOOL-CAUGHT failure's sentence text rather than a live exception (the shape <c>ToHttpResult</c> already
    /// classifies for its 503-vs-500 split), so a 57014 surfaced through a tool's own
    /// <c>McpHelpers.FormatError</c> envelope counts the same way a raw exception would. Reuses
    /// <see cref="Hosting.DarlingWebFailureLog.IsStatementTimeoutSentence"/> — the web surface's own sentence
    /// matcher — rather than a second regex, so a 503-for-57014 on the wire and a <see cref="ReadOutcome.Timeout"/>
    /// sample can never disagree about which sentences count. A 53400 sentence (#7938, the store's
    /// <c>temp_file_limit</c> refusing the read's spill) is <see cref="ReadOutcome.Limit"/> through the same anchored
    /// shape, <see cref="Hosting.DarlingWebFailureLog.IsConfigurationLimitSentence"/>, so the web's read health
    /// records it as the limit the live exception would be, not as an error.</summary>
    public static ReadOutcome ClassifySentence(string sentence, CancellationToken requestToken)
    {
        if (requestToken.IsCancellationRequested)
        {
            return ReadOutcome.Cancelled;
        }

        if (sentence is not null && Hosting.DarlingWebFailureLog.IsConfigurationLimitSentence(sentence))
        {
            return ReadOutcome.Limit;
        }

        if (sentence is not null && Hosting.DarlingWebFailureLog.IsStatementTimeoutSentence(sentence))
        {
            return ReadOutcome.Timeout;
        }

        return ReadOutcome.Error;
    }

    /// <summary>The bytes a <c>timed_out</c> status answer begins with: <c>McpHelpers.Status</c> writes <c>status</c> first in compact
    /// JSON, so the prefix is exact against the one producer, and a prefix test spares a data page a parse on every read.</summary>
    internal const string TimedOutEnvelopePrefix = "{\"status\":\"timed_out\",";

    /// <summary>#11776: whether the text is a status answer whose status is <c>timed_out</c>, the word a read answers with when the
    /// service's own deadline stopped it (it answers as a payload, not as the error envelope <see cref="ClassifySentence"/> reads). The
    /// one test both read surfaces share: the MCP filter calls it on the GCF-decoded text and the web read loop on the tool's JSON.</summary>
    internal static bool IsTimedOutAnswer(string? text) =>
        text is not null && text.AsSpan().TrimStart().StartsWith(TimedOutEnvelopePrefix.AsSpan(), StringComparison.Ordinal);
}
