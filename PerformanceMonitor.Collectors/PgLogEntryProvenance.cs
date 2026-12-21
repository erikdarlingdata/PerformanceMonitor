/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #4058: whether a log entry that LOOKS like a deadlock report or an <c>auto_explain</c> plan capture was written by
/// one of those subsystems, rather than by a client's PL/pgSQL <c>RAISE</c> built to imitate one. A client controls its
/// message, detail and SQLSTATE completely, so what distinguishes the forgery is WHO wrote it. Two signals:
/// <see cref="RaisedByPlpgsql"/> reads <c>Context</c>, whose INNERMOST frame is " line N at RAISE" for a RAISE, while a
/// genuine report has an SPI or lock-wait frame. <see cref="ReportedByOther"/> reads <c>Location</c> (filled only under
/// <c>log_error_verbosity = verbose</c>), which names the writing C function: <c>DeadLockReport</c>,
/// <c>explain_ExecutorEnd</c> or <c>exec_stmt_raise</c>.
///
/// <para>The check is PARTIAL. A RAISE from PL/Perl, PL/Tcl or a C function has no PL/pgSQL <c>Context</c> line, and
/// <c>Location</c> is empty at any verbosity but verbose and on the stderr deadlock route (its text ends before
/// <c>LOCATION:</c>). At <c>terse</c> PostgreSQL drops <c>Context</c> too, so a forged record passes. Under a non-English
/// <c>lc_messages</c> the frame does not start "PL/pgSQL function " and the context check fails open.</para>
/// </summary>
internal static class PgLogEntryProvenance
{
    private const string FunctionFramePrefix = "PL/pgSQL function ";
    private const string InlineCodeBlockLiteral = "inline_code_block";
    private const string LineToken = " line ";
    private const string AtToken = " at ";
    private const string RaiseKind = "RAISE";

    /// <summary>
    /// True when the INNERMOST frame of <paramref name="e"/>'s <c>Context</c> is a PL/pgSQL function or DO block (named
    /// <c>inline_code_block</c>) whose statement kind is exactly <c>RAISE</c>. False when <c>Context</c> is empty, and for a
    /// genuine deadlock raised BY a statement inside a function, whose innermost frame is an SPI frame
    /// (<c>SQL statement ".."</c>, <c>SQL expression ".."</c>) or a lock-wait frame.
    ///
    /// <para>The signature is walked character by character with a quote toggle rather than split on the first '\n',
    /// because a quoted function name can contain a newline, or text shaped like " line 1 at SQL statement", and a
    /// quoted type name can contain '(' or ')'. Only an UNQUOTED paren changes depth.</para>
    ///
    /// <para>Anything that does not parse returns false (fail open). <see cref="ReportedByOther"/> covers a RAISE from
    /// PL/Perl, PL/Tcl or C only under verbose logging, and <c>errhidecontext</c> can blank <c>Context</c> below ERROR.</para>
    /// </summary>
    internal static bool RaisedByPlpgsql(PgLogEntry e)
    {
        if (string.IsNullOrEmpty(e.Context))
        {
            return false;
        }

        var context = e.Context;

        if (!context.StartsWith(FunctionFramePrefix, StringComparison.Ordinal))
        {
            return false;
        }

        int afterSignature;

        var rest = context.AsSpan(FunctionFramePrefix.Length);

        /* A DO block prints no argument list: the frame reads inline_code_block, then " line N at KIND". The
           literal plus the line token together, not the bare word, because a client can CREATE FUNCTION
           inline_code_block(...) and its frame must still be parsed as a signature, or its RAISE would fail open. */
        if (rest.StartsWith(InlineCodeBlockLiteral + LineToken))
        {
            /* A DO block: PostgreSQL names it "inline_code_block" rather than a signature, and no
               parenthesized argument list follows it. */
            afterSignature = FunctionFramePrefix.Length + InlineCodeBlockLiteral.Length;
        }
        else
        {
            var openParen = IndexOfUnquotedChar(context, FunctionFramePrefix.Length, '(');

            if (openParen < 0)
            {
                return false;
            }

            var closeParen = MatchingCloseParen(context, openParen);

            if (closeParen < 0)
            {
                return false;
            }

            afterSignature = closeParen + 1;
        }

        if (!context.AsSpan(afterSignature).StartsWith(LineToken, StringComparison.Ordinal))
        {
            return false;
        }

        var digitsStart = afterSignature + LineToken.Length;
        var i = digitsStart;

        while (i < context.Length && char.IsAsciiDigit(context[i]))
        {
            i++;
        }

        if (i == digitsStart)
        {
            /* " line " with no digits after it isn't the shape a real frame ever has. */
            return false;
        }

        if (!context.AsSpan(i).StartsWith(AtToken, StringComparison.Ordinal))
        {
            return false;
        }

        var kindStart = i + AtToken.Length;
        var newline = context.IndexOf('\n', kindStart);
        var kindEnd = newline < 0 ? context.Length : newline;
        var kind = context[kindStart..kindEnd].TrimEnd('\r');

        return string.Equals(kind, RaiseKind, StringComparison.Ordinal);
    }

    /// <summary>
    /// The index of the first <paramref name="target"/> in <paramref name="s"/> at or after <paramref name="start"/> that sits
    /// OUTSIDE a double-quoted run, or -1. A doubled <c>""</c> (the escape for a quote inside a quoted identifier) toggles
    /// twice, netting no change.
    /// </summary>
    private static int IndexOfUnquotedChar(string s, int start, char target)
    {
        var inQuotes = false;

        for (var i = start; i < s.Length; i++)
        {
            var c = s[i];

            if (c == '"')
            {
                inQuotes = !inQuotes;
                continue;
            }

            if (!inQuotes && c == target)
            {
                return i;
            }
        }

        return -1;
    }

    /// <summary>
    /// The index of the <c>)</c> matching the <c>(</c> at <paramref name="openParen"/>, tracking double-quote state and
    /// paren depth (so <c>numeric(10,2)</c> nested in the argument list is walked over), or -1 if the signature never closes.
    /// </summary>
    private static int MatchingCloseParen(string s, int openParen)
    {
        var inQuotes = false;
        var depth = 0;

        for (var i = openParen; i < s.Length; i++)
        {
            var c = s[i];

            if (c == '"')
            {
                inQuotes = !inQuotes;
                continue;
            }

            if (inQuotes)
            {
                continue;
            }

            if (c == '(')
            {
                depth++;
            }
            else if (c == ')')
            {
                depth--;

                if (depth == 0)
                {
                    return i;
                }
            }
        }

        return -1;
    }

    /// <summary>
    /// True when <paramref name="e"/>'s <c>Location</c> is filled (verbose logging only) and does NOT start with
    /// <paramref name="expectedFunction"/>. False when <c>Location</c> is empty (any other verbosity, or a stderr deadlock
    /// candidate cut before <c>LOCATION:</c>): that is not a clearance, the caller falls back to <see cref="RaisedByPlpgsql"/>.
    /// </summary>
    internal static bool ReportedByOther(PgLogEntry e, string expectedFunction)
    {
        ArgumentException.ThrowIfNullOrEmpty(expectedFunction);

        if (string.IsNullOrEmpty(e.Location))
        {
            return false;
        }

        return !e.Location.StartsWith(expectedFunction, StringComparison.Ordinal);
    }
}
