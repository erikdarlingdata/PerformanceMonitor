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
/// Whose deadline cancelled a PostgreSQL statement, which decides which machine an operator goes to. Three-valued because the
/// evidence is: a bool would force every unproven cancel into a confident answer that names a machine and a knob.
///
/// <para><see cref="CollectorFaultCancelOrigin"/> is a struct, so <c>default</c>, <c>new()</c> and a dictionary miss all produce
/// the first member. It is explicitly ZERO so an unexamined default claims nothing instead of stating that the target's
/// <c>statement_timeout</c> fired. The values are written out so reordering cannot move the zero.</para>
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
/// Who cancelled a PostgreSQL statement, carried with the evidence that decided it (#3118).
///
/// <para>The SQLSTATE cannot answer this. <c>57014</c> is <c>query_canceled</c>, which PostgreSQL raises for the target's own
/// <c>statement_timeout</c>, a <c>pg_cancel_backend()</c> from elsewhere, and a client CancelRequest (what Npgsql sends when its
/// own <c>CommandTimeout</c> expires). <c>PgBaselineProvider.IsCommandTimeout</c> unions <c>57014</c> with
/// <c>TimeoutException</c> correctly for "did it run out of time", but "whose clock ran out" needs more.</para>
///
/// <para>The message text discriminates: <c>canceling statement due to statement timeout</c> against <c>canceling statement due
/// to user request</c>. <see cref="For"/> reads it, and only the <c>statement_timeout</c> wording earns
/// <see cref="PostgresCancelSource.TargetStatementTimeout"/>.</para>
///
/// <para>The allow-list of one wording is deliberately narrow: everything else lands on
/// <see cref="PostgresCancelSource.Unproven"/>, so a wrong match costs a weaker sentence rather than a confidently wrong
/// machine. PostgreSQL translates its messages under <c>lc_messages</c> (<c>pg_plan_capture_readiness</c>'s
/// <c>message_locale</c> facet reports that), <c>user request</c> is also what an external <c>pg_cancel_backend()</c> says, and a
/// future version may reword any of it.</para>
///
/// <para>One value rather than an origin and a message, so a caller cannot pass one and drop the other.</para>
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
    /// Reads the origin off <paramref name="exception"/>.
    ///
    /// <para>Total, and not resting on the caller's filter: the client-side deadline is identified by the
    /// <see cref="TimeoutException"/> Npgsql wraps, and a fault carrying neither that nor <c>57014</c> is
    /// <see cref="PostgresCancelSource.Unproven"/>, not ours by default.</para>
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
