/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Npgsql;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Whose deadline cancelled a PostgreSQL statement. Three-valued, because a bool would force an unproven cancel into a confident
/// answer. <see cref="CollectorFaultCancelOrigin"/> is a struct, so <c>Unproven</c> is written as ZERO: an unexamined default
/// claims nothing instead of blaming the target's <c>statement_timeout</c>.
/// </summary>
internal enum PostgresCancelSource
{
    /// <summary>A cancel the fault does not attribute to either side. Zero deliberately — see the type
    /// summary.</summary>
    Unproven = 0,

    /// <summary>The target's own <c>statement_timeout</c>, changed on the monitored server.</summary>
    TargetStatementTimeout = 1,

    /// <summary>This service's command deadline, changed here.</summary>
    OurCommandDeadline = 2,
}

/// <summary>
/// Who cancelled a PostgreSQL statement, with the evidence (#3118). SQLSTATE <c>57014</c> cannot say: the target's
/// <c>statement_timeout</c>, <c>pg_cancel_backend()</c> and Npgsql's CancelRequest on <c>CommandTimeout</c> all raise it. The
/// message text discriminates, so <see cref="For"/> gives <see cref="PostgresCancelSource.TargetStatementTimeout"/> only to the
/// statement_timeout wording. That allow-list is narrow because <c>lc_messages</c> translates messages, <c>user request</c>
/// also means an external cancel, and wording can change. One value, so a caller cannot pass the origin and drop the evidence.
/// </summary>
internal readonly record struct CollectorFaultCancelOrigin(PostgresCancelSource Source, string? ServerText)
{
    /// <summary><c>query_canceled</c>. Named, so a test asserts the same code the classification reads
    /// rather than retyping it and proving only its own transcription.</summary>
    internal const string QueryCanceled = "57014";

    /// <summary>The fragment of <c>canceling statement due to statement timeout</c> that identifies the
    /// knob. A fragment rather than the whole message, so a version appending detail still matches — and
    /// narrow enough that a wording naming anything ELSE as the reason misses it, the observed
    /// <c>due to user request</c> included. Named for the same reason as the code above.</summary>
    internal const string StatementTimeoutWording = "statement timeout";

    /// <summary>
    /// Reads the origin off <paramref name="exception"/>, without relying on the caller's filter. Npgsql's own deadline is a
    /// <see cref="TimeoutException"/>, and a fault with neither that nor <c>57014</c> is <see cref="PostgresCancelSource.Unproven"/>.
    /// </summary>
    internal static CollectorFaultCancelOrigin For(Exception exception)
    {
        if (exception is PostgresException { SqlState: QueryCanceled } cancelled)
        {
            var text = cancelled.MessageText;

            if (!string.IsNullOrWhiteSpace(text)
                && text.Contains(StatementTimeoutWording, StringComparison.OrdinalIgnoreCase))
            {
                return new CollectorFaultCancelOrigin(PostgresCancelSource.TargetStatementTimeout, text);
            }

            return new CollectorFaultCancelOrigin(
                PostgresCancelSource.Unproven,
                string.IsNullOrWhiteSpace(text) ? null : text);
        }

        /* The three shapes PostgresTargetProvider.Classify already treats as Npgsql's own deadline. Read
           here rather than derived from Classify because Classify answers CommandTimeout for the server's
           cancel as well - that collapse is the thing this type exists to undo, so consuming its answer
           would consume the collapse with it. */
        if (exception is TimeoutException
            || exception.InnerException is TimeoutException
            || exception.GetBaseException() is TimeoutException)
        {
            return new CollectorFaultCancelOrigin(PostgresCancelSource.OurCommandDeadline, null);
        }

        return new CollectorFaultCancelOrigin(PostgresCancelSource.Unproven, null);
    }
}
