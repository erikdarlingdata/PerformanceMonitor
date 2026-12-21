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
using System.Security.Cryptography;
using System.Text;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// File-I/O building blocks for the #4215 migration (#4336): back up <c>postgresql.conf</c>, write the two new
/// files in the order crash safety depends on, and stamp the data directory once the write is verified.
/// </summary>
internal static class ManagedConfMigrationSteps
{
    /// <summary>The rule version recorded in the verified stamp. Bump this only when the migration's write
    /// rules change in a way that makes an old stamp's promise no longer trustworthy.</summary>
    internal const int RuleVersion = 1;

    /// <summary>The stamp file's name, in the data directory alongside <c>postgresql.conf</c>.</summary>
    internal const string StampFileName = "darling-managed.conf.verified";

    private const string BackupPrefix = "postgresql.conf.pre-4215.";
    private const string BackupSuffix = ".bak";
    private const string BackupTimestampFormat = "yyyyMMddTHHmmssZ";

    /// <summary>
    /// Backs up <paramref name="postgresqlConfPath"/> to <c>postgresql.conf.pre-4215.&lt;utcNow&gt;.bak</c> in
    /// <paramref name="dataDir"/> (rule 1) and returns the backup a failed attempt restores from. If the newest
    /// matching backup already holds the file's current bytes, no second one is made and that path is returned.
    /// If the file differs from it, an edit happened between attempts, so a new backup is taken and the older ones stay.
    /// A resumed attempt restores from the newest backup for the same reason.
    /// </summary>
    internal static string BackupOriginal(string dataDir, string postgresqlConfPath, DateTime utcNow)
    {
        var existing = Directory.GetFiles(dataDir, BackupPrefix + "*" + BackupSuffix);
        if (existing.Length > 0)
        {
            Array.Sort(existing, StringComparer.Ordinal);
            var newest = existing[^1];
            if (File.ReadAllBytes(newest).AsSpan().SequenceEqual(File.ReadAllBytes(postgresqlConfPath)))
            {
                return newest;
            }
        }

        /* The name carries the second. A second attempt inside the same second takes the next free one,
           so the newest backup still sorts last and is never overwritten. */
        var stamp = utcNow;
        string backupPath;
        while (File.Exists(backupPath = Path.Combine(
                   dataDir,
                   BackupPrefix + stamp.ToString(BackupTimestampFormat, System.Globalization.CultureInfo.InvariantCulture) + BackupSuffix)))
        {
            stamp = stamp.AddSeconds(1);
        }

        File.Copy(postgresqlConfPath, backupPath, overwrite: false);
        return backupPath;
    }

    /// <summary>
    /// Test seam: invoked by <see cref="WriteTwoSteps"/> after step 1 (the managed file) and before step 2
    /// (<c>postgresql.conf</c>) to force the crash the two-step design must survive. Production leaves it null.
    /// </summary>
    internal static Action? FailBetweenSteps;

    /// <summary>
    /// Writes the managed file, then <c>postgresql.conf</c>, each atomically (rule 4). The managed file goes first
    /// because it is harmless while nothing includes it. A crash between the steps leaves the old
    /// <c>postgresql.conf</c> in force, and a re-run converges on the same bytes. A step 1 failure throws before
    /// <c>postgresql.conf</c> is touched.
    /// </summary>
    internal static void WriteTwoSteps(string dataDir, string managedConfText, string newPostgresqlConfText)
    {
        var managedConfPath = Path.Combine(dataDir, ManagedConfFile.FileName);
        if (!ManagedConfFile.TryReplaceAtomic(
                managedConfPath,
                managedConfText,
                ManagedConfFile.DefaultMaxReplaceAttempts,
                ManagedConfFile.DefaultReplaceRetryDelay,
                out var managedError))
        {
            throw new IOException(
                FormattableString.Invariant($"Failed to write {managedConfPath}."),
                managedError);
        }

        FailBetweenSteps?.Invoke();

        var postgresqlConfPath = Path.Combine(dataDir, "postgresql.conf");
        if (!ManagedConfFile.TryReplaceAtomic(
                postgresqlConfPath,
                newPostgresqlConfText,
                ManagedConfFile.DefaultMaxReplaceAttempts,
                ManagedConfFile.DefaultReplaceRetryDelay,
                out var confError))
        {
            throw new IOException(
                FormattableString.Invariant($"Failed to write {postgresqlConfPath}."),
                confError);
        }
    }

    /// <summary>
    /// Writes the verified stamp atomically: the SHA-256 of <paramref name="managedConfText"/> and the rule version, one
    /// per line, so <see cref="IsVerified"/> can tell a stale stamp from a current one.
    /// </summary>
    internal static void WriteVerifiedStamp(string dataDir, string managedConfText)
    {
        var hashHex = Sha256Hex(managedConfText);
        var stampPath = Path.Combine(dataDir, StampFileName);
        var content = FormattableString.Invariant($"sha256:{hashHex}\nrule:{RuleVersion}\n");
        if (!ManagedConfFile.TryReplaceAtomic(
                stampPath,
                content,
                ManagedConfFile.DefaultMaxReplaceAttempts,
                ManagedConfFile.DefaultReplaceRetryDelay,
                out var error))
        {
            throw new IOException(FormattableString.Invariant($"Failed to write {stampPath}."), error);
        }
    }

    /// <summary>
    /// True only if the stamp parses into a sha256 and a rule line, the sha256 equals the SHA-256 of the current
    /// <c>darling-managed.conf</c> bytes, and the rule equals <see cref="RuleVersion"/>. Every other case, including
    /// no stamp or no managed file, is false: a stamp that cannot be proven current counts as missing.
    /// </summary>
    internal static bool IsVerified(string dataDir)
    {
        var stampPath = Path.Combine(dataDir, StampFileName);
        var managedConfPath = Path.Combine(dataDir, ManagedConfFile.FileName);

        if (!File.Exists(stampPath) || !File.Exists(managedConfPath))
        {
            return false;
        }

        string stampText;
        try
        {
            stampText = File.ReadAllText(stampPath);
        }
        catch (IOException)
        {
            return false;
        }

        var lines = stampText.Replace("\r\n", "\n", StringComparison.Ordinal).Split('\n');
        string? stampedHash = null;
        int? stampedRule = null;
        foreach (var line in lines)
        {
            if (line.StartsWith("sha256:", StringComparison.Ordinal))
            {
                stampedHash = line["sha256:".Length..];
            }
            else if (line.StartsWith("rule:", StringComparison.Ordinal))
            {
                if (int.TryParse(
                        line["rule:".Length..],
                        System.Globalization.NumberStyles.Integer,
                        System.Globalization.CultureInfo.InvariantCulture,
                        out var parsedRule))
                {
                    stampedRule = parsedRule;
                }
            }
        }

        if (stampedHash is null || stampedRule is null || stampedRule.Value != RuleVersion)
        {
            return false;
        }

        var currentText = File.ReadAllText(managedConfPath);
        var currentHash = Sha256Hex(currentText);
        return string.Equals(stampedHash, currentHash, StringComparison.OrdinalIgnoreCase);
    }

    private static string Sha256Hex(string text)
    {
        var bytes = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false).GetBytes(text);
        var hash = SHA256.HashData(bytes);
        return Convert.ToHexString(hash).ToLowerInvariant();
    }

    /// <summary>The pending file's name, in the data directory alongside <c>postgresql.conf</c> (#4336):
    /// the only record of the BEFORE <c>pg_file_settings</c> snapshot and the prior managed-file text
    /// (when one existed) once <see cref="WriteTwoSteps"/> has overwritten both files — a crash after that
    /// point has nothing else to compare the after-snapshot against, or to restore to.</summary>
    internal const string PendingFileName = "darling-managed.conf.pending";

    private const char FieldNullTag = 'N';
    private const char FieldValueTag = 'V';

    /// <summary>
    /// Writes <see cref="PendingFileName"/> atomically (#4336): the before snapshot (tab-separated, each field escaped
    /// by <see cref="EncodeField(string?)"/> so tabs and newlines in a value round-trip) and, on the leading line, the prior
    /// managed-file text (null for a first migration). After a crash this file is the only record of "before", so a failed
    /// write must abort before <see cref="BackupOriginal"/>.
    /// </summary>
    internal static void WritePending(string dataDir, IReadOnlyList<FileSettingRow> before, string? priorManagedText)
    {
        var sb = new StringBuilder();
        sb.Append(EncodeField(priorManagedText)).Append('\n');
        foreach (var row in before)
        {
            sb.Append(EncodeField(row.SourceFile)).Append('\t')
              .Append(EncodeField(row.SourceLine?.ToString(System.Globalization.CultureInfo.InvariantCulture))).Append('\t')
              .Append(EncodeField(row.Name)).Append('\t')
              .Append(EncodeField(row.Setting)).Append('\t')
              .Append(row.Applied ? '1' : '0').Append('\t')
              .Append(EncodeField(row.Error)).Append('\n');
        }

        var pendingPath = Path.Combine(dataDir, PendingFileName);
        if (!ManagedConfFile.TryReplaceAtomic(
                pendingPath,
                sb.ToString(),
                ManagedConfFile.DefaultMaxReplaceAttempts,
                ManagedConfFile.DefaultReplaceRetryDelay,
                out var error))
        {
            throw new IOException(FormattableString.Invariant($"Failed to write {pendingPath}."), error);
        }
    }

    /// <summary>
    /// Reads back what <see cref="WritePending"/> wrote. False (outputs empty or null) when there is no pending file, or
    /// when its content cannot be parsed (#4336). A corrupt or truncated field never throws, so the caller's PendingVerify
    /// handling can name the reason itself.
    /// </summary>
    internal static bool TryReadPending(
        string dataDir,
        out IReadOnlyList<FileSettingRow> before,
        out string? priorManagedText)
    {
        before = Array.Empty<FileSettingRow>();
        priorManagedText = null;

        var pendingPath = Path.Combine(dataDir, PendingFileName);
        if (!File.Exists(pendingPath))
        {
            return false;
        }

        try
        {
            var text = File.ReadAllText(pendingPath);
            var normalized = text.Replace("\r\n", "\n", StringComparison.Ordinal);
            var lines = normalized.Split('\n');

            var parsedPriorManagedText = DecodeField(lines[0]);

            var rows = new List<FileSettingRow>();
            for (var i = 1; i < lines.Length; i++)
            {
                if (lines[i].Length == 0)
                {
                    continue;
                }

                var fields = lines[i].Split('\t');
                if (fields.Length != 6)
                {
                    return false;
                }

                var sourceLineText = DecodeField(fields[1]);
                int? sourceLine = null;
                if (sourceLineText is not null)
                {
                    if (!int.TryParse(
                            sourceLineText,
                            System.Globalization.NumberStyles.Integer,
                            System.Globalization.CultureInfo.InvariantCulture,
                            out var parsedSourceLine))
                    {
                        return false;
                    }

                    sourceLine = parsedSourceLine;
                }

                rows.Add(new FileSettingRow(
                    SourceFile: DecodeField(fields[0]),
                    SourceLine: sourceLine,
                    Name: DecodeField(fields[2]),
                    Setting: DecodeField(fields[3]),
                    Applied: fields[4] == "1",
                    Error: DecodeField(fields[5])));
            }

            priorManagedText = parsedPriorManagedText;
            before = rows;
            return true;
        }
        catch (IOException)
        {
            before = Array.Empty<FileSettingRow>();
            priorManagedText = null;
            return false;
        }
    }

    /// <summary>Deletes <see cref="PendingFileName"/>, if present. Best-effort is not appropriate here — a
    /// pending file left behind after a completed run (verified or restored) would make the NEXT start read a
    /// stale "before" that no longer describes anything, so a delete failure is allowed to throw.</summary>
    internal static void DeletePending(string dataDir)
    {
        var pendingPath = Path.Combine(dataDir, PendingFileName);
        if (File.Exists(pendingPath))
        {
            File.Delete(pendingPath);
        }
    }

    /// <summary>
    /// Restores the pre-migration state (#4336), on a mismatch or an after-snapshot throw: <paramref name="backupPath"/>'s
    /// bytes go back to <c>postgresql.conf</c> atomically. A non-null <paramref name="priorManagedText"/> replaces
    /// <c>darling-managed.conf</c> verbatim. Null leaves it absent, which keeps the directory as it was. Never touches
    /// the backup or pending file, the caller deletes those.
    /// </summary>
    internal static void RestoreOriginal(string dataDir, string backupPath, string? priorManagedText)
    {
        var postgresqlConfPath = Path.Combine(dataDir, "postgresql.conf");
        var backupText = File.ReadAllText(backupPath);
        if (!ManagedConfFile.TryReplaceAtomic(
                postgresqlConfPath,
                backupText,
                ManagedConfFile.DefaultMaxReplaceAttempts,
                ManagedConfFile.DefaultReplaceRetryDelay,
                out var confError))
        {
            throw new IOException(FormattableString.Invariant($"Failed to restore {postgresqlConfPath}."), confError);
        }

        var managedConfPath = Path.Combine(dataDir, ManagedConfFile.FileName);
        if (priorManagedText is null)
        {
            if (File.Exists(managedConfPath))
            {
                File.Delete(managedConfPath);
            }

            return;
        }

        if (!ManagedConfFile.TryReplaceAtomic(
                managedConfPath,
                priorManagedText,
                ManagedConfFile.DefaultMaxReplaceAttempts,
                ManagedConfFile.DefaultReplaceRetryDelay,
                out var managedError))
        {
            throw new IOException(FormattableString.Invariant($"Failed to restore {managedConfPath}."), managedError);
        }
    }

    /// <summary>Encodes one pending-file field (#4336): <see cref="FieldNullTag"/> for null, else
    /// <see cref="FieldValueTag"/> then <paramref name="value"/> with backslash escaped first, then tab and newline, so
    /// <see cref="DecodeField"/> round-trips it exactly.</summary>
    private static string EncodeField(string? value)
    {
        if (value is null)
        {
            return FieldNullTag.ToString();
        }

        var escaped = value
            .Replace("\\", "\\\\", StringComparison.Ordinal)
            .Replace("\t", "\\t", StringComparison.Ordinal)
            .Replace("\n", "\\n", StringComparison.Ordinal)
            .Replace("\r", "\\r", StringComparison.Ordinal);
        return FieldValueTag + escaped;
    }

    private static string? DecodeField(string field)
    {
        if (field.Length == 0 || field[0] == FieldNullTag)
        {
            return null;
        }

        var escaped = field[1..];
        var sb = new StringBuilder(escaped.Length);
        for (var i = 0; i < escaped.Length; i++)
        {
            if (escaped[i] == '\\' && i + 1 < escaped.Length)
            {
                i++;
                sb.Append(escaped[i] switch
                {
                    '\\' => '\\',
                    't' => '\t',
                    'n' => '\n',
                    'r' => '\r',
                    _ => escaped[i],
                });
            }
            else
            {
                sb.Append(escaped[i]);
            }
        }

        return sb.ToString();
    }
}
