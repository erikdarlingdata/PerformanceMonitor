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
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The per-store secret that keys the two identities a log event is stored with, <c>raw_line_hash</c> and
/// <c>statement_fingerprint</c> (#4004): HMAC-SHA-256 under a 32-byte key the service generates and keeps OUTSIDE the store.
///
/// <para>Keyed because an unkeyed SHA-256 over text a store reader can mostly rebuild let them enumerate the literals offline
/// (#3996's review recovered a four-digit PIN from a stored <c>raw_line_hash</c>, and a dollar-quoted body leaked through the
/// fingerprint, since <see cref="PgLogTextRedactor.RedactStatement"/> does not mask it). The key is never in the store, never
/// logged, and neither hash is returned by any surface.</para>
///
/// <para>One key per store for its life: every log-event read dedupes on <c>raw_line_hash</c> and the lock-wait facts group on
/// <c>statement_fingerprint</c>. The service loads it once at start, shares it with every transport, and never replaces one that
/// exists. Two stores have two keys.</para>
///
/// <para>Rows stored before #4004 keep unkeyed hashes until retention drops them (the raw text was never stored, so they cannot
/// be re-keyed). The first cycle after the upgrade stores each entry still in the tail's overlap window once more, and a
/// statement shape's fingerprint changes once (#4013).</para>
///
/// <para>A class, not a record, holding only the derived subkeys, and <see cref="ToString"/> names no byte of any, so no
/// generated member can put key material in a log line.</para>
/// </summary>
public sealed class PgLogHashKey
{
    /// <summary>The key's length: 256 bits, SHA-256's block-internal width and the HMAC key size RFC 2104 recommends.</summary>
    public const int KeyLength = 32;

    /// <summary>How many bytes of the HMAC each identity keeps: 128 bits, 32 hex characters, the width the unkeyed
    /// hashes had, so the columns and every read over them are unchanged.</summary>
    public const int HashBytes = 16;

    /// <summary>
    /// What a collector run records when it has no key to hash with. The service log's start-up error names the file and the
    /// reason, so the collection_log row alone tells an operator it is a key problem and not a target problem.
    /// </summary>
    public const string UnavailableMessage =
        "PostgreSQL log events are not collected: this service has no log-hash key (#4004). The key is loaded once at "
        + "service start, and the service log's start-up error names the key file and why it could not be used. The "
        + "service does not replace a key it cannot use on its own, because a new key gives every stored log event a new "
        + "identity; fix the file's access, or delete it to have the next start generate a new one.";

    private static readonly Regex s_whitespace = new(@"\s+", RegexOptions.CultureInvariant);

    private readonly byte[] _rawLineKey;
    private readonly byte[] _fingerprintKey;
    private readonly byte[] _deadlockAlertKey;

    /// <param name="key">Exactly <see cref="KeyLength"/> bytes of key material.</param>
    /// <exception cref="ArgumentException">The key is not <see cref="KeyLength"/> bytes.</exception>
    public PgLogHashKey(ReadOnlySpan<byte> key)
    {
        if (key.Length != KeyLength)
        {
            throw new ArgumentException(
                "A log-hash key is " + KeyLength.ToString(System.Globalization.CultureInfo.InvariantCulture) + " bytes.",
                nameof(key));
        }

        /* One subkey per identity, derived from the store's key (domain separation): the same text hashed as a raw
           line and as a statement gives two unrelated values, so neither column can be matched against the other. */
        _rawLineKey = HMACSHA256.HashData(key, "darling-pg-log-raw-line-v1"u8);
        _fingerprintKey = HMACSHA256.HashData(key, "darling-pg-log-statement-fingerprint-v1"u8);
        _deadlockAlertKey = HMACSHA256.HashData(key, "darling-pg-deadlock-alert-key-v1"u8);
    }

    /// <summary>What <see cref="DeadlockAlertKey"/>'s value starts with. Never the shape of a report hash (32 hex
    /// characters) or a report identity (<c>at-</c>), so a key rewritten once is not taken for either again.</summary>
    public const string DeadlockAlertKeyTag = "hk-";

    /// <summary>
    /// A stored deadlock alert's incident key whose report cannot be found, keyed (#4012). Such a key may be the SHA-256
    /// of a report's raw graph (the #4005 era), a test for the literals #4004 removed. Under its own subkey (domain separation
    /// from <see cref="RawLineHash"/>), so two alerts that shared a key still share one.
    /// </summary>
    public string DeadlockAlertKey(string reportKey)
    {
        ArgumentNullException.ThrowIfNull(reportKey);
        return DeadlockAlertKeyTag
            + Convert.ToHexString(HMACSHA256.HashData(_deadlockAlertKey, Encoding.UTF8.GetBytes(reportKey)), 0, HashBytes);
    }

    /// <summary>
    /// Identity of one log ENTRY across sightings, over the entry's raw text. The self-hosted tail re-reads an overlapping
    /// window every cycle, and the reads dedupe on this as the deadlock reads do on <c>deadlock_hash</c>. Over the RAW text so
    /// two entries that store alike (the same error from one statement shape with two values, in the same millisecond, from the
    /// same pid) stay two events.
    /// </summary>
    public string RawLineHash(string? rawText) =>
        Convert.ToHexString(HMACSHA256.HashData(_rawLineKey, Encoding.UTF8.GetBytes(rawText ?? string.Empty)), 0, HashBytes);

    /// <summary>
    /// Identity of a statement SHAPE, over <see cref="PgLogTextRedactor.RedactStatement"/>'s output: executions with different
    /// literals fingerprint alike. Whitespace is normalised so a re-indented statement matches its siblings. Case is kept,
    /// because quoted PostgreSQL identifiers are case-sensitive. Null in, null out.
    /// </summary>
    public string? Fingerprint(string? redactedStatement)
    {
        if (string.IsNullOrWhiteSpace(redactedStatement))
        {
            return null;
        }

        var normalised = s_whitespace.Replace(redactedStatement.Trim(), " ");
        return Convert.ToHexString(HMACSHA256.HashData(_fingerprintKey, Encoding.UTF8.GetBytes(normalised)), 0, HashBytes);
    }

    /// <summary>
    /// <paramref name="logEvent"/> with its two identities computed under this key from the entry it was parsed from. The
    /// classifier's step after a family parser claims an entry (<see cref="PgLogEventClassifier"/>), so no event leaves the
    /// pipeline without them. The statement is never stored, only its fingerprint.
    /// </summary>
    public PgLogEvent Stamp(PgLogEvent logEvent, in PgLogEntry entry) => logEvent with
    {
        /* #12049: a slow_statement line carries its SQL in the primary message, not in a STATEMENT companion. */
        StatementFingerprint = Fingerprint(PgLogTextRedactor.RedactStatement(
            entry.Statement ?? (string.Equals(logEvent.Family, PgLogFamilies.SlowStatement, StringComparison.Ordinal)
                ? PgSlowStatementEventParser.StatementOf(entry)
                : null))),
        RawLineHash = RawLineHash(entry.RawText),
    };

    /// <summary>The type's name and nothing else: no byte of key material.</summary>
    public override string ToString() => nameof(PgLogHashKey);
}
