/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11728: three PostgreSQL log shapes that carry a credential and were kept as written, because the text around
/// them is prose. A failed login's DETAIL quotes the matched <c>pg_hba.conf</c> line (with <c>ldapbindpasswd=</c> or
/// <c>radiussecrets=</c>), a failed archive command's DETAIL quotes the command, and a failed <c>COPY ... PROGRAM</c>
/// quotes the program. Each line below is the text PostgreSQL 18.7 wrote when the shape was provoked, with the
/// credential replaced by <c>TESTSECRET</c>. The file, the line number and the message's own words stay.
/// </summary>
public sealed class PgLogCommandAndHbaLineTests
{
    private const string Secret = "TESTSECRET";
    private const string HbaFile = "/srv/pg/data/pg_hba.conf";

    private const string LdapRule =
        "host all ldapuser 127.0.0.1/32 ldap ldapserver=127.0.0.1 ldapport=1 ldapbinddn=\"cn=svc,dc=example\" ldapbindpasswd=TESTSECRET ldapsearchattribute=uid ldapbasedn=\"dc=example\"";

    /* A catalogue form filled: %s, %d, %llu and %m in order, or %n$s where the catalogue reorders them. */
    private static string Fill(string format, params string[] args)
    {
        var next = 0;
        return Regex.Replace(format, @"%(?:(?<position>[0-9])\$)?(?:llu|d|s|m)", m =>
            args[(m.Groups["position"].Success ? m.Groups["position"].Value[0] - '0' : ++next) - 1]);
    }

    [Fact]
    public void AFailedLdapLoginsDetail_KeepsTheFileAndLineNumber_AndDropsTheQuotedLine()
    {
        var detail = "Connection matched file \"" + HbaFile + "\" line 1: \"" + LdapRule + "\"";

        var masked = PgLogTextRedactor.RedactDetail(detail);

        Assert.DoesNotContain(Secret, masked, StringComparison.Ordinal);
        Assert.Equal("Connection matched file \"" + HbaFile + "\" line 1: \"?\"", masked);
    }

    [Fact]
    public void AFailedRadiusLoginsDetail_DropsTheQuotedLine_AndTheOlderFormKeepsItsLineNumber()
    {
        var radius = "host all raduser 127.0.0.1/32 radius radiusservers=127.0.0.1 radiussecrets=TESTSECRET radiusports=1";

        var current = PgLogTextRedactor.RedactDetail("Connection matched file \"" + HbaFile + "\" line 2: \"" + radius + "\"");
        var older = PgLogTextRedactor.RedactDetail("Connection matched pg_hba.conf line 12: \"" + radius + "\"");

        Assert.Equal("Connection matched file \"" + HbaFile + "\" line 2: \"?\"", current);
        Assert.Equal("Connection matched pg_hba.conf line 12: \"?\"", older);
    }

    [Fact]
    public void AConnectionLineAfterTheLoginsOwnProse_IsMaskedAndTheProseKept()
    {
        var detail = "Role \"ldapuser\" does not exist.\nConnection matched file \"" + HbaFile + "\" line 1: \"" + LdapRule + "\"";

        var masked = PgLogTextRedactor.RedactDetail(detail);

        Assert.Equal("Role \"ldapuser\" does not exist.\nConnection matched file \"" + HbaFile + "\" line 1: \"?\"", masked);
    }

    [Fact]
    public void EveryCataloguesConnectionLine_IsMaskedInItsSlot()
    {
        foreach (var format in PgLogTextRedactor.HbaMatchDetailFormats)
        {
            var masked = PgLogTextRedactor.RedactDetail(Fill(format, HbaFile, "7", LdapRule));
            Assert.NotNull(masked);
            Assert.DoesNotContain(Secret, masked, StringComparison.Ordinal);
            Assert.Contains(HbaFile, masked, StringComparison.Ordinal);
            Assert.Contains("7", masked, StringComparison.Ordinal);
        }

        foreach (var format in PgLogTextRedactor.HbaMatchOlderDetailFormats)
        {
            var masked = PgLogTextRedactor.RedactDetail(Fill(format, "7", LdapRule));
            Assert.NotNull(masked);
            Assert.DoesNotContain(Secret, masked, StringComparison.Ordinal);
            Assert.Contains("7", masked, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void AConnectionLineInAWordingThisBuildDoesNotRead_IsWithheldWhole()
    {
        var detail = "Connection matched file \"" + HbaFile + "\" at line 1 using rule: \"" + LdapRule + "\"";

        var masked = PgLogTextRedactor.RedactDetail(detail);

        Assert.Equal(PgLogTextRedactor.WithheldValues, masked);
    }

    [Fact]
    public void AnOlderWordingThisBuildHasNoCatalogueFor_IsWithheldByTheFileName_AndTheLinesAroundItKept()
    {
        /* Test values: the German and French renderings of the PostgreSQL 15 wording are not in the 18.7 catalogues. */
        var german = "Verbindung stimmte mit pg_hba.conf-Zeile 3 \u00fcberein: \u00bbhost all all 0.0.0.0/0 ldap ldapbindpasswd=TESTSECRET\u00ab";
        var french = "La connexion correspond \u00e0 la ligne 3 de pg_hba.conf : \u00ab host all all 0.0.0.0/0 radius radiussecrets=TESTSECRET \u00bb";

        foreach (var line in new[] { german, french })
        {
            Assert.Equal(PgLogTextRedactor.WithheldValues, PgLogTextRedactor.RedactDetail(line));
            Assert.Equal(
                "Role \"ldapuser\" does not exist.\n" + PgLogTextRedactor.WithheldValues,
                PgLogTextRedactor.RedactDetail("Role \"ldapuser\" does not exist.\n" + line));
            Assert.Equal(
                PgLogTextRedactor.WithheldValues + "\nThis line stays.",
                PgLogTextRedactor.RedactDetail(line + "\nThis line stays."));
        }
    }

    [Fact]
    public void AnEnglishConnectionLineAForm_Matches_KeepsItsFileNameAndLineNumber()
    {
        var detail = "Role \"ldapuser\" does not exist.\nConnection matched pg_hba.conf line 12: \"" + LdapRule + "\"";

        var masked = PgLogTextRedactor.RedactDetail(detail);

        Assert.Equal("Role \"ldapuser\" does not exist.\nConnection matched pg_hba.conf line 12: \"?\"", masked);
    }

    [Fact]
    public void AFailedArchiveCommandsDetail_KeepsItsWords_AndDropsTheCommand()
    {
        var detail = "The failed archive command was: nonexistent-cmd --account-key TESTSECRET pg_wal\\000000010000000000000002";

        var masked = PgLogTextRedactor.RedactDetail(detail);

        Assert.Equal("The failed archive command was: ?", masked);
    }

    [Fact]
    public void EveryCataloguesArchiveCommandDetail_DropsTheCommand()
    {
        foreach (var format in PgLogTextRedactor.ArchiveCommandDetailFormats)
        {
            var masked = PgLogTextRedactor.RedactDetail(Fill(format, "az storage blob upload --account-key TESTSECRET \"%p\" 'x'"));
            Assert.NotNull(masked);
            Assert.DoesNotContain(Secret, masked, StringComparison.Ordinal);
            Assert.Contains("?", masked, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void AFailedCopyProgramsMessage_KeepsItsWords_AndDropsTheCommandLine()
    {
        const string command = "curl -H \"Authorization: Bearer TESTSECRET\" http://127.0.0.1:1/";

        Assert.Equal("program \"?\" failed", PgLogTextRedactor.RedactMessage("program \"" + command + "\" failed"));
        Assert.Equal("42501: program \"?\" failed", PgLogTextRedactor.RedactMessage("42501: program \"" + command + "\" failed"));
        Assert.Equal(
            "could not execute command \"?\": No such file or directory",
            PgLogTextRedactor.RedactMessage("could not execute command \"" + command + "\": No such file or directory"));
    }

    [Fact]
    public void AFailedRecoveryCommandsWarning_KeepsTheParameterAndHowItFailed_AndDropsTheCommand()
    {
        const string how = "child process exited with exit code 1";

        Assert.Equal(
            "archive_cleanup_command \"?\": " + how,
            PgLogTextRedactor.RedactMessage("archive_cleanup_command \"pg_archivecleanup --key TESTSECRET /arch %r\": " + how));
        Assert.Equal(
            "recovery_end_command \"?\": " + how,
            PgLogTextRedactor.RedactMessage("recovery_end_command \"notify --token TESTSECRET\": " + how));
    }

    [Fact]
    public void EveryCataloguesCommandMessage_DropsTheCommandLine()
    {
        const string command = "tool --token TESTSECRET \"quoted\"";

        foreach (var format in PgLogTextRedactor.ProgramFailedMessageFormats)
        {
            AssertMasked(PgLogTextRedactor.RedactMessage(Fill(format, command)));
        }

        foreach (var format in PgLogTextRedactor.CommandNotExecutedMessageFormats)
        {
            AssertMasked(PgLogTextRedactor.RedactMessage(Fill(format, command, "No such file or directory")));
        }

        foreach (var name in PgLogTextRedactor.RecoveryCommandNames)
        {
            foreach (var format in PgLogTextRedactor.RecoveryCommandMessageFormats)
            {
                AssertMasked(PgLogTextRedactor.RedactMessage(Fill(format, name, command, "child process exited with exit code 1")));
            }
        }

        static void AssertMasked(string? masked)
        {
            Assert.NotNull(masked);
            Assert.DoesNotContain(Secret, masked, StringComparison.Ordinal);
            Assert.DoesNotContain("quoted", masked, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void OrdinaryProse_IsKeptAsWritten()
    {
        string[] details =
        [
            "Role \"app\" does not exist.",
            "Password does not match for user \"app\".",
            "child process exited with exit code 7",
            "The archive command succeeded.",
        ];
        foreach (var detail in details)
        {
            Assert.Equal(detail, PgLogTextRedactor.RedactDetail(detail));
        }

        string[] messages =
        [
            "archive command failed with exit code 1",
            "LDAP authentication failed for user \"ldapuser\"",
            "could not execute query",
            "archive_cleanup_command is not set",
            "a program that failed",
        ];
        foreach (var message in messages)
        {
            Assert.Equal(message, PgLogTextRedactor.RedactMessage(message));
        }
    }

    [Fact]
    public void ACapturedStoreLogEntry_IsMaskedLikeTheCollectorsCopy()
    {
        const string prefix = "2026-12-15 00:14:22.247 UTC [13772] ";
        var sample = prefix + "FATAL:  LDAP authentication failed for user \"ldapuser\"\n"
            + prefix + "DETAIL:  Connection matched file \"" + HbaFile + "\" line 1: \"" + LdapRule + "\"";

        var (_, masked) = StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.UnclassifiedClass, "LDAP authentication failed for user \"ldapuser\"", sample);

        Assert.NotNull(masked);
        Assert.DoesNotContain(Secret, masked, StringComparison.Ordinal);
        Assert.Contains("DETAIL:  Connection matched file \"" + HbaFile + "\" line 1: \"?\"", masked, StringComparison.Ordinal);
        Assert.Equal((masked), StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.UnclassifiedClass, "LDAP authentication failed for user \"ldapuser\"", masked).Sample);
    }

    [Fact]
    public void ACapturedStoreLogCopyProgramEntry_IsMaskedLikeTheCollectorsCopy()
    {
        const string prefix = "2026-12-15 00:14:36.411 UTC [26940] ";
        var sample = prefix + "ERROR:  program \"curl -H \"Authorization: Bearer TESTSECRET\" http://127.0.0.1:1/\" failed\n"
            + prefix + "DETAIL:  child process exited with exit code 7";

        var (_, masked) = StoreLogClassifier.MaskStoredEvent(StoreLogClassifier.UnclassifiedClass, "program \"curl\" failed", sample);

        Assert.NotNull(masked);
        Assert.DoesNotContain(Secret, masked, StringComparison.Ordinal);
        Assert.Contains("ERROR:  program \"?\" failed", masked, StringComparison.Ordinal);
        Assert.Contains("DETAIL:  child process exited with exit code 7", masked, StringComparison.Ordinal);
    }
}
