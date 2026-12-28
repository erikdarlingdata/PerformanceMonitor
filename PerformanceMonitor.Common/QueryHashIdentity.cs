/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Security.Cryptography;
using System.Text;

namespace PerformanceMonitor.Common;

/// <summary>
/// #5711: what a stored <c>query_hash</c> is worth as a query identity on the long-query trace.
/// <para>The trace's <c>sqlserver.query_hash</c> action is statement-level, so batch and attention events carry
/// <c>0</c> (SQL Server 2016 to 2019). That means unknown, so grouping or joining on the raw value merges them all.</para>
/// <para><see cref="Identity"/> keys a row by its real hash, else by <see cref="StatementFingerprint"/> over the stored
/// (scrubbed) text, else NULL, which joins no group.</para>
/// <para>#5758: the ONE definition. <c>PerformanceMonitor.Analysis.SameStatementPileupDetector.StatementIdentity</c>
/// calls <see cref="Identity"/>, and <c>QueryHashIdentityTests</c> pins the cases (#3684).</para>
/// </summary>
public static class QueryHashIdentity
{
    /// <summary>Prefix on a text fingerprint, so a fingerprint can never read as, or collide with, a hash.</summary>
    public const string FingerprintPrefix = "text:";

    /// <summary>#13865: what a grouped row shows in place of a text when <see cref="IsUnknown"/> is true for its hash: statements that
    /// have nothing in common add up in it. The Query Heatmap's sentence (#13856).</summary>
    public const string SharedText = "-- no text: statements without a query hash of their own share this one";

    /// <summary>#13865: why a plan action on such a row finds nothing.</summary>
    public const string SharedNoPlanText = "Several statements without a query hash share this row, so no plan is looked up for it.";

    /// <summary>#13865: <paramref name="text"/>, or <see cref="SharedText"/> for a hash that is no statement's identity.</summary>
    public static string TextFor(string? hash, string text) => IsUnknown(hash) ? SharedText : text;

    /// <summary>True for NULL, empty, and any all-zero value (<c>0</c>, <c>0x0000000000000000</c>): no usable hash.</summary>
    public static bool IsUnknown(string? hash)
    {
        if (string.IsNullOrWhiteSpace(hash))
        {
            return true;
        }

        var span = hash.AsSpan().Trim();
        if (span.Length > 2 && span[0] == '0' && (span[1] == 'x' || span[1] == 'X'))
        {
            span = span[2..];
        }

        foreach (var c in span)
        {
            if (c != '0')
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>#13879: the SQL twin of not <see cref="IsUnknown"/> for a column that stores <c>0x</c> and 16 digits (query_stats).
    /// It is never NULL, so a row without a hash is left out.</summary>
    public static string KnownSql(string column) =>
        $"({column} IS NOT NULL AND {column} <> '' AND {column} <> '0x0000000000000000')";

    /// <summary>
    /// #5980: the one text a query-tag key uses for a hash. The DMV and Query Store collectors store <c>0x</c> plus 16
    /// hex digits; the long-query trace stores the raw XE <c>uint64</c> as decimal digits. A query seen by both must
    /// be one key, so a decimal value becomes <c>0x</c> plus 16 upper-case hex digits, a <c>0x</c> value is returned
    /// trimmed with its digits upper-cased, and an <see cref="IsUnknown"/> value (or text that is neither) yields NULL.
    /// </summary>
    public static string? CanonicalKey(string? hash)
    {
        var known = KnownHash(hash);
        if (known is null)
        {
            return null;
        }

        if (known.Length > 2 && known[0] == '0' && (known[1] == 'x' || known[1] == 'X'))
        {
            /* The resolver compares hashes ignoring case, so the key's digits are folded to one case here (#6020). */
            return "0x" + known[2..].ToUpperInvariant();
        }

        return ulong.TryParse(known, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var value)
            ? "0x" + value.ToString("X16", System.Globalization.CultureInfo.InvariantCulture)
            : known;
    }

    /// <summary>
    /// #6455: whether text can be the key of a NEW query-tag assignment: <c>0x</c> and 1 to 16 hex digits, or up to 20 decimal
    /// digits that fit an unsigned 64-bit number (the shapes the collectors store), and not the did-not-say hash
    /// (<see cref="IsUnknown"/>). Both products' assign tools ask this one question.
    /// </summary>
    public static bool IsAssignableHash(string? hash)
    {
        var known = KnownHash(hash);
        if (known is null)
        {
            return false;
        }

        if (known.Length > 2 && known[0] == '0' && (known[1] == 'x' || known[1] == 'X'))
        {
            var digits = known.AsSpan(2);
            if (digits.Length > 16)
            {
                return false;
            }

            foreach (var c in digits)
            {
                if (!Uri.IsHexDigit(c))
                {
                    return false;
                }
            }

            return true;
        }

        return ulong.TryParse(known, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out _);
    }

    /// <summary>The trimmed hash, or NULL when <see cref="IsUnknown"/>.</summary>
    public static string? KnownHash(string? hash) => IsUnknown(hash) ? null : hash!.Trim();

    /// <summary>#13865: a handle or plan hash of the row <paramref name="hash"/> keys. A row of several statements has none of its own.</summary>
    public static string? OwnValue(string? hash, string? value) => IsUnknown(hash) ? null : value;

    /// <summary>
    /// A stable 16-hex-character fingerprint of the statement text (lower-cased, whitespace runs collapsed), prefixed
    /// with <see cref="FingerprintPrefix"/>. NULL for no text, and for the withheld-statement marker: that marker is
    /// stored for ANY statement a collector withheld, so a fingerprint over it would put every withheld statement in one
    /// group, the same collapse this class exists to prevent.
    /// </summary>
    public static string? StatementFingerprint(string? statementText)
    {
        if (string.IsNullOrWhiteSpace(statementText)
            || string.Equals(statementText.Trim(), SensitiveStatements.PlaceholderText, StringComparison.Ordinal))
        {
            return null;
        }

        var sb = new StringBuilder(statementText.Length);
        var lastWasSpace = false;
        foreach (var c in statementText.Trim())
        {
            if (char.IsWhiteSpace(c))
            {
                if (!lastWasSpace)
                {
                    sb.Append(' ');
                    lastWasSpace = true;
                }
            }
            else
            {
                sb.Append(char.ToLowerInvariant(c));
                lastWasSpace = false;
            }
        }

        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(sb.ToString()));
        return FingerprintPrefix + Convert.ToHexString(bytes).ToLowerInvariant()[..16];
    }

    /// <summary>The row's identity: its real hash (lower-cased), else the statement fingerprint, else NULL.</summary>
    public static string? Identity(string? hash, string? statementText) =>
        KnownHash(hash)?.ToLowerInvariant() ?? StatementFingerprint(statementText);
}
