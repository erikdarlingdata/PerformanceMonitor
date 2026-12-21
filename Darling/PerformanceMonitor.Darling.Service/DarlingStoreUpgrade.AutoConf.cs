/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.NetworkInformation;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

internal sealed partial class DarlingStoreUpgrade
{
    /* ============================ postgresql.auto.conf carry (#4253) ============================ */

    /// <summary>
    /// One <c>name = value</c> assignment from a postgresql.auto.conf. <see cref="RawLine"/> is the exact source line, so it
    /// reaches the new cluster byte-for-byte (the file is read as UTF-8, #4280). A setting's value is never logged.
    /// </summary>
    internal readonly record struct AutoConfSetting(string Name, string DisplayValue, string RawLine);

    /// <summary>
    /// Parses postgresql.auto.conf's restricted grammar: one <c>name = value</c> or <c>name value</c> assignment per non-blank,
    /// non-comment line (PostgreSQL makes the <c>=</c> optional, #4280).
    /// ALTER SYSTEM single-quotes every value and doubles an embedded quote and backslash, as <c>guc-file.l</c> reads back.
    /// An unquoted token is accepted too. A name assigned more than once keeps the LAST occurrence.
    /// A line whose name fails <see cref="s_validGucName"/>, or a <c>name value</c> line with no space or tab to split on, is
    /// skipped. Only its 1-based number is returned in <paramref name="skippedLines"/>, because the text before the assumed
    /// boundary may be part of the VALUE (#4280).
    /// </summary>
    internal static IReadOnlyList<AutoConfSetting> ParseAutoConf(string content, out IReadOnlyList<int> skippedLines)
    {
        var order = new List<string>();
        var byName = new Dictionary<string, AutoConfSetting>(StringComparer.OrdinalIgnoreCase);
        var skipped = new List<int>();

        using var reader = new StringReader(content);
        string? line;
        var lineNumber = 0;
        while ((line = reader.ReadLine()) is not null)
        {
            lineNumber++;
            /* PostgreSQL's guc-file.l tokenizer treats only ' ' and '\t' as whitespace — NOT the full
               Unicode set string.Trim() strips (e.g. U+00A0 NBSP). Matching that keeps a line PostgreSQL
               itself would not split on from being mis-split here (#4280 round-2 Low 2). */
            var trimmed = line.Trim(' ', '\t');
            if (trimmed.Length == 0 || trimmed[0] == '#')
            {
                continue;
            }

            /* The '=' is optional in PostgreSQL's own grammar (guc-file.l) — ALTER SYSTEM always writes one,
               a hand-edited "name value" line need not. With none, the name is the first whitespace run and
               everything after it is the value; with one, it is the boundary, exactly as before. Either way
               this only decides where the NAME ends — never assumed safe to log; see the method summary. */
            string name;
            string valueField;
            var eq = trimmed.IndexOf('=');
            if (eq < 0)
            {
                var ws = 0;
                while (ws < trimmed.Length && trimmed[ws] != ' ' && trimmed[ws] != '\t')
                {
                    ws++;
                }

                if (ws >= trimmed.Length)
                {
                    /* A bare token with nothing after it — no space/tab for guc-file.l to split on, so
                       there is no value to carry. Not a silent continue: the line could not be parsed,
                       so it is reported the same way an invalid name is (line number only). */
                    skipped.Add(lineNumber);
                    continue;
                }

                name = trimmed[..ws];
                valueField = trimmed[(ws + 1)..].Trim(' ', '\t');
            }
            else
            {
                name = trimmed[..eq].Trim(' ', '\t');
                valueField = trimmed[(eq + 1)..].Trim(' ', '\t');
            }

            if (!s_validGucName.IsMatch(name))
            {
                skipped.Add(lineNumber);
                continue;
            }

            var display = DecodeAutoConfValue(valueField);
            if (display is null)
            {
                continue;
            }

            if (!byName.ContainsKey(name))
            {
                order.Add(name);
            }

            byName[name] = new AutoConfSetting(name, display, line);
        }

        skippedLines = skipped;
        return order.Select(n => byName[n]).ToList();
    }

    /// <summary>
    /// Decodes one auto.conf value: single-quoted with '' and \\ escapes, or an unquoted bare token. Null for a value it
    /// cannot make sense of (an unterminated quote), so the caller skips the line rather than carrying a guess.
    /// </summary>
    private static string? DecodeAutoConfValue(string rawValue)
    {
        if (rawValue.Length == 0)
        {
            return null;
        }

        if (rawValue[0] != '\'')
        {
            var end = 0;
            while (end < rawValue.Length && !char.IsWhiteSpace(rawValue[end]) && rawValue[end] != '#')
            {
                end++;
            }

            return end == 0 ? null : rawValue[..end];
        }

        var builder = new StringBuilder();
        var i = 1;
        while (i < rawValue.Length)
        {
            var c = rawValue[i];
            if (c == '\'')
            {
                if (i + 1 < rawValue.Length && rawValue[i + 1] == '\'')
                {
                    builder.Append('\'');
                    i += 2;
                    continue;
                }

                /* The closing quote. Anything after it (a trailing comment) is not part of the value —
                   ALTER SYSTEM never writes one, so there is nothing meaningful to keep. */
                return builder.ToString();
            }

            if (c == '\\' && i + 1 < rawValue.Length)
            {
                var next = rawValue[i + 1];
                builder.Append(next switch
                {
                    '\\' => '\\',
                    '\'' => '\'',
                    'n' => '\n',
                    't' => '\t',
                    'r' => '\r',
                    'b' => '\b',
                    'f' => '\f',
                    _ => next,
                });
                i += 2;
                continue;
            }

            builder.Append(c);
            i++;
        }

        /* Unterminated quote — malformed; the caller drops the line rather than carrying a guess. */
        return null;
    }

    /// <summary>What <see cref="CarryAutoConfAsync"/> did, for the caller's own summary line and for tests.</summary>
    internal readonly record struct AutoConfCarryResult(
        IReadOnlyList<string> CarriedNames,
        IReadOnlyList<string> RejectedNames);

    /// <summary>The header postgresql.auto.conf always carries, even with nothing else in it — ALTER SYSTEM's
    /// own two lines. The one place this literal is written; every header-only reset uses this constant
    /// rather than restating it (#4280 round-2 part 2, item 2).</summary>
    internal const string AutoConfHeaderOnly =
        "# Do not edit this file manually!\n# It will be overwritten by the ALTER SYSTEM command.\n";

    /// <summary>
    /// Records where <see cref="CarryAutoConfAsync"/>'s carry is across a crash between its steps or starts (#4280). Line 1
    /// is the state (<see cref="AutoConfCarryStateCarrying"/> or <see cref="AutoConfCarryStateTrialPassed"/>), then the carried
    /// setting NAMES one per line, never a value. Deleted at every reset and after the first good real start.
    /// </summary>
    internal const string AutoConfCarryStateMarkerFileName = "darling-autoconf-carry.state";

    internal const string AutoConfCarryStateCarrying = "carrying";
    internal const string AutoConfCarryStateTrialPassed = "trial-passed";

    /// <summary>One state/names read of <see cref="AutoConfCarryStateMarkerFileName"/>.</summary>
    internal readonly record struct AutoConfCarryMarker(string State, IReadOnlyList<string> Names);

    /// <summary>The marker's state and names, or null when it is missing or unreadable — a no-op read (#4280
    /// items 2 and 4): a marker this cannot make sense of must never block a start.</summary>
    internal AutoConfCarryMarker? TryReadAutoConfCarryMarker(string dataDirectory)
    {
        var path = Path.Combine(dataDirectory, AutoConfCarryStateMarkerFileName);
        try
        {
            if (!File.Exists(path))
            {
                return null;
            }

            var lines = File.ReadAllLines(path);
            return lines.Length == 0 ? null : new AutoConfCarryMarker(lines[0], lines[1..]);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning(
                "Could not read the auto.conf carry-state marker at {Path} ({Message}) — treated as absent.",
                path, ex.Message);
            return null;
        }
    }

    /// <summary>Writes <see cref="AutoConfCarryStateMarkerFileName"/>: <paramref name="state"/> on line 1, then
    /// <paramref name="names"/> one per line, never a value.</summary>
    private static void WriteAutoConfCarryMarker(string dataDirectory, string state, IEnumerable<string> names)
        => File.WriteAllText(
            Path.Combine(dataDirectory, AutoConfCarryStateMarkerFileName),
            state + "\n" + string.Join("\n", names));

    /// <summary>Deletes <see cref="AutoConfCarryStateMarkerFileName"/> if present. Every exit that no longer
    /// needs it — a good real start, the already-running path, or as part of
    /// <see cref="ResetAutoConfCarryAsync"/> — calls this rather than deleting the file a new way.</summary>
    internal static void TryDeleteAutoConfCarryMarker(string dataDirectory)
        => TryDeleteFile(Path.Combine(dataDirectory, AutoConfCarryStateMarkerFileName));

    /// <summary>Resets postgresql.auto.conf to header-only, logs <paramref name="marker"/>'s names (never values) as
    /// dropped, and deletes the marker. Shared by the item 2 real-start fallback and the item 4 leftover-"carrying"
    /// recovery. Returns false only when the header-only write failed: the marker then stays so the next start retries, and
    /// the caller must not claim the carry was dropped. True otherwise.</summary>
    internal async Task<bool> ResetAutoConfCarryAsync(string dataDirectory, AutoConfCarryMarker marker, string reason)
    {
        var autoConfPath = Path.Combine(dataDirectory, "postgresql.auto.conf");
        try
        {
            await File.WriteAllTextAsync(autoConfPath, AutoConfHeaderOnly, CancellationToken.None);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning(
                "Could not reset {Path} to header-only ({Message}); the carry-state marker is kept so the next start tries again.",
                autoConfPath, ex.Message);
            return false;
        }

        if (marker.Names.Count > 0)
        {
            _logger.LogWarning(
                "NOT carried: {Names} — {Reason}. postgresql.auto.conf reset to header-only.",
                string.Join(", ", marker.Names), reason);
        }

        TryDeleteAutoConfCarryMarker(dataDirectory);
        return true;
    }

    /// <summary>
    /// Whether a GUC name might hold a credential: <c>primary_conninfo</c>, <c>archive_command</c>, <c>restore_command</c>,
    /// <c>ssl_passphrase_command</c> (#4280). PostgreSQL's reject reason often repeats the value, so a matching name gets no
    /// reason logged. Matched loosely and case-insensitively, erring toward withholding.
    /// </summary>
    private static bool NameMayHoldASecret(string name)
        => s_secretNameFragments.Any(fragment => name.Contains(fragment, StringComparison.OrdinalIgnoreCase));

    /* ==================== operator postgresql.conf below-include-line carry (#4358) ==================== */

    /// <summary>What <see cref="CarryOperatorConfLinesAsync"/> did — counts only, never a line's own text
    /// (same discipline as <see cref="AutoConfCarryResult"/>): a comment, or blank line among the
    /// below-include region always counts as carried since it is never probed.</summary>
    internal readonly record struct OperatorConfLineCarryResult(int CarriedCount, int RejectedCount);

    internal Task<OperatorConfLineCarryResult> CarryOperatorConfLinesAsync(
        string oldDataDirectory,
        string newDataDirectory,
        string newBinDirectory,
        string? originalConfPath,
        CancellationToken cancellationToken)
        => CarryOperatorConfLinesAsync(
            oldDataDirectory, newDataDirectory, newBinDirectory, originalConfPath,
            (exePath, arguments, timeout, token) => DarlingManagedPostgres.RunToolAsync(exePath, arguments, timeout, token),
            cancellationToken);

    /// <summary>
    /// Carries the OLD cluster's <c>postgresql.conf</c> lines below the <c>darling-managed.conf</c> include into the NEW
    /// cluster's, appended AFTER the legacy blocks <c>context.AppendManagedConf</c> wrote (#4358), so an operator line still
    /// wins, as <see cref="ManagedConfMigration.Rewrite"/>'s rule 3 does for the same-major case. Each ASSIGNMENT line is
    /// probed alone against the NEW binaries with <c>postgres -C</c>, as <see cref="CarryAutoConfAsync"/> does, and a rejected
    /// line is logged and skipped. Comments, blanks and include directives (<see cref="s_confIncludeDirectiveNames"/>) are
    /// carried unconditionally, marked with <see cref="ManagedConfMigration.MovedOperatorLinesComment"/>.
    /// Never throws, so it cannot brick a completed upgrade. An unexpected exception resets the new <c>postgresql.conf</c> to
    /// its pre-carry baseline and logs a warning naming <paramref name="originalConfPath"/> as the manual fallback, the file
    /// <see cref="CarryConfAfterSwapAsync"/>'s save step reported. Null when nothing was saved, and the old directory's own
    /// file is named then.
    /// </summary>
    internal async Task<OperatorConfLineCarryResult> CarryOperatorConfLinesAsync(
        string oldDataDirectory,
        string newDataDirectory,
        string newBinDirectory,
        string? originalConfPath,
        Func<string, string, TimeSpan, CancellationToken, Task<(int ExitCode, string Output)>> probe,
        CancellationToken cancellationToken)
    {
        var none = new OperatorConfLineCarryResult(0, 0);

        var sourcePath = Path.Combine(oldDataDirectory, "postgresql.conf");
        if (!File.Exists(sourcePath))
        {
            _logger.LogInformation(
                "No postgresql.conf in the pre-upgrade data directory — nothing to carry below the include into the upgraded store.");
            return none;
        }

        var oldConfText = await File.ReadAllTextAsync(sourcePath, cancellationToken);
        var candidateLines = ManagedConfMigration.ExtractOperatorLinesBelowInclude(oldConfText);
        if (candidateLines.Count == 0)
        {
            _logger.LogInformation(
                "The pre-upgrade postgresql.conf has no operator lines below the darling-managed.conf include to carry.");
            return none;
        }

        var newConfPath = Path.Combine(newDataDirectory, "postgresql.conf");
        var baseline = await File.ReadAllTextAsync(newConfPath, cancellationToken);
        if (baseline.Length > 0 && !baseline.EndsWith('\n'))
        {
            baseline += "\n";
        }

        var originalConf = originalConfPath ?? sourcePath;
        var postgresExe = Path.Combine(newBinDirectory, "postgres.exe");
        var goodLines = new List<string>();
        var carried = 0;
        var rejected = 0;

        try
        {
            foreach (var rawLine in candidateLines)
            {
                var (_, name, _) = DarlingManagedPostgres.ParseConfText(rawLine).FirstOrDefault();

                if (name is null || s_confIncludeDirectiveNames.Contains(name, StringComparer.OrdinalIgnoreCase))
                {
                    /* A comment, blank line, or an operator include directive — never probed, always carried
                       (see s_confIncludeDirectiveNames and the method summary above). */
                    goodLines.Add(rawLine);
                    carried++;
                    continue;
                }

                /* One candidate at a time, against the LEGACY-APPENDED baseline only (never a previously
                   accepted candidate) — the same isolation CarryAutoConfAsync gives each auto.conf setting,
                   so one bad line cannot be blamed on, or hide behind, another. */
                await File.WriteAllTextAsync(newConfPath, baseline + rawLine + "\n", cancellationToken);

                var (exitCode, output) = await probe(
                    postgresExe,
                    $"-C \"{name}\" -D \"{newDataDirectory}\"",
                    s_confProbeTimeout,
                    cancellationToken);

                if (exitCode == 0)
                {
                    goodLines.Add(rawLine);
                    carried++;
                    _logger.LogInformation(
                        "Carried {Name} from the pre-upgrade postgresql.conf's below-include region.", name);
                }
                else
                {
                    rejected++;
                    if (NameMayHoldASecret(name) || name.Contains('.'))
                    {
                        /* Same withholding rule CarryAutoConfAsync applies to auto.conf settings (#4280 round-2
                           Q3): PostgreSQL's own reject reason can repeat the offending value verbatim. */
                        _logger.LogWarning(
                            "NOT carried: {Name} — the new PostgreSQL binaries reject it (reason withheld: the " +
                            "name suggests it may hold a credential, or names an extension setting whose reason " +
                            "could). The original line is kept in {OriginalConf}.",
                            name, originalConf);
                    }
                    else
                    {
                        _logger.LogWarning(
                            "NOT carried: {Name} — the new PostgreSQL binaries reject it: {Reason}. The original " +
                            "line is kept in {OriginalConf}.",
                            name, output, originalConf);
                    }
                }
            }

            var finalContent = baseline;
            if (goodLines.Count > 0)
            {
                finalContent += ManagedConfMigration.MovedOperatorLinesComment + "\n" +
                    string.Join(string.Empty, goodLines.Select(l => l + "\n"));
            }

            await File.WriteAllTextAsync(newConfPath, finalContent, cancellationToken);
        }
        catch (Exception ex)
        {
            /* Never brick a completed upgrade over this carry (same posture as CarryAutoConfAsync's own
               catch) — put postgresql.conf back to its pre-carry (legacy-appended) baseline and let the
               caller's post-commit handler finish the upgrade regardless. */
            try
            {
                await File.WriteAllTextAsync(newConfPath, baseline, CancellationToken.None);
            }
            catch (Exception resetEx)
            {
                _logger.LogWarning(
                    "Carrying operator postgresql.conf lines below the include did not finish ({Reason}), and " +
                    "resetting postgresql.conf to its pre-carry content also failed ({ResetReason}) — check " +
                    "{Path} by hand against the original in {OriginalConf}.",
                    ex.Message, resetEx.Message, newConfPath, originalConf);
                return none;
            }

            _logger.LogWarning(
                "Carrying operator postgresql.conf lines below the include did not finish ({Reason}) — " +
                "postgresql.conf was reset to its pre-carry content. The originals are kept in {OriginalConf}.",
                ex.Message, originalConf);
            return none;
        }

        _logger.LogInformation(
            "postgresql.conf below-include lines carried: {Carried} of {Total} pre-upgrade line(s) kept, {Rejected} rejected.",
            carried, candidateLines.Count, rejected);

        return new OperatorConfLineCarryResult(carried, rejected);
    }
}
