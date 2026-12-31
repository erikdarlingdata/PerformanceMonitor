/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>#12816: the Security list, the Viewer's rows and the shipped web words (the web half is skipped without Node).</summary>
public sealed class PgSecurityListTests
{
    private static PgDisplay.SecurityCheckRow Row(string check, string state, long? count, string? items, string? reason = null) =>
        PgDisplay.SecurityCheck(new DarlingPgSecurityChecksReader.PgSecurityCheckRow(
            check, "server", null, state, count, items, reason, new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc)));

    [Fact]
    public void EachState_HasItsWords_AndNotVisibleIsNeverDrawnAsOk()
    {
        var rows = new[] { "ok", "review", "warning", "not_visible", "not_applicable" }.Select(s => Row("hba_md5", s, 0, "[]", "why")).ToArray();

        Assert.Equal(new[] { "OK", "Review", "Warning", "Not visible", "Does not apply" }, rows.Select(r => r.State));
        Assert.Equal(
            new[] { HealthSeverity.Healthy, HealthSeverity.Warning, HealthSeverity.Warning, HealthSeverity.Unknown, HealthSeverity.Unknown },
            rows.Select(r => r.Severity));
        Assert.Equal(new long?[] { 0, 0, 0, null, null }, rows.Select(r => r.Found));
        Assert.Equal("why", rows[3].Details);
    }

    [Fact]
    public void AnOldOk_IsNotDrawnAsCurrent()
    {
        var row = new DarlingPgSecurityChecksReader.PgSecurityCheckRow("hba_md5", "server", null, "ok", 0, "[]", null, DateTime.UtcNow);
        var old = PgDisplay.SecurityCheck(row with { IsOld = true });

        Assert.Equal(HealthSeverity.Unknown, old.Severity);
        Assert.NotEqual(PgDisplay.SecurityCheck(row).State, old.State);
    }

    [Fact]
    public void AnEmptyGrid_SaysNoRunYet_OnlyWhenNoRunIsLogged()
    {
        Assert.Equal(PgSecurityCheckText.NoRunYet, ViewerServerTab.SecurityChecksEmptyText("srv", null, null, null).Short);

        var failed = ViewerServerTab.SecurityChecksEmptyText("srv", "ERROR", "boom-42", DateTime.UtcNow);
        Assert.NotEqual(PgSecurityCheckText.NoRunYet, failed.Short);

        /* With stored rows, a failed last run and an unread database are both said, and a clean run says nothing. */
        var at = new DateTime(2026, 5, 4, 3, 2, 0, DateTimeKind.Utc);
        var both = ViewerServerTab.SecurityChecksNote(["locked"], PgSecurityCheckText.LastRunFailedNote("ERROR", "boom-42", at.AddHours(6), at));
        Assert.Contains("2026-05-04 03:02", both.Short, StringComparison.Ordinal);
        Assert.Contains("locked", both.Short, StringComparison.Ordinal);
        Assert.Contains("boom-42", both.Full, StringComparison.Ordinal);
        Assert.Equal(("", null), ViewerServerTab.SecurityChecksNote([], PgSecurityCheckText.LastRunFailedNote("SUCCESS", null, at, at)));
        Assert.Contains("boom-42", failed.Full, StringComparison.Ordinal);
    }

    [Fact]
    public void Details_ShowThreeItems_AndCountTheRestFromTheStoredCount()
    {
        var roles = """[{"role":"a"},{"role":"b"},{"role":"c"},{"role":"d"}]""";

        Assert.Contains("a, b, c and 57 more", Row("superuser_logins", "review", 60, roles).Details, StringComparison.Ordinal);
        Assert.Contains(
            "line 91 host all from 10.0.0.0/8",
            Row("hba_no_password", "warning", 1, """[{"line":91,"type":"host","database":["all"],"user":["all"],"address":"10.0.0.0/8"}]""").Details, StringComparison.Ordinal);
        Assert.Contains(
            "app_user from 10.0.0.4 (3)",
            Row("unencrypted_sessions", "warning", 1, """[{"user":"app_user","client_address":"10.0.0.4","sessions":3}]""").Details, StringComparison.Ordinal);
        Assert.Contains(
            "r has pg_read_server_files",
            Row("server_access_logins", "review", 1, """[{"role":"r","granted":"pg_read_server_files"}]""").Details, StringComparison.Ordinal);
    }

    /* A flagged rule can be gone from the file and still be in force, so a clean answer names the reload too. */
    [Theory]
    [InlineData("hba_no_password", "ok", true)]
    [InlineData("hba_md5", "warning", true)]
    [InlineData("password_encryption", "ok", false)]
    public void ARuleCheck_SaysThatTheFileIsInForceAfterAReload(string check, string state, bool named)
    {
        Assert.Equal(named, Row(check, state, 0, "[]").Details.Contains("after a reload", StringComparison.Ordinal));
        Assert.Equal(named, PgSecurityCheckText.WhatItMeans(check).Contains("after a reload", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("""[{"role":"role_a"},{"role":"role_b"}]""", true)]
    [InlineData("[]", false)]
    [InlineData("not json", false)]
    public void AFinding_HoldsTheMeaning_TheItems_AndTheFix(string items, bool named)
    {
        var details = Row("superuser_logins", "warning", 2, items).Details;

        Assert.StartsWith(PgSecurityCheckText.WhatItMeans("superuser_logins"), details, StringComparison.Ordinal);
        Assert.EndsWith(PgSecurityCheckText.HowToFix("superuser_logins")!, details, StringComparison.Ordinal);
        Assert.Equal(named, details.Contains("role_a, role_b", StringComparison.Ordinal));
        Assert.Equal("", Row("superuser_logins", "ok", 2, items).Details);
    }

    private static JsonElement RunPage()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "pg-security-list-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped web script cannot be run.");
            throw; // not reached: Assert.Skip throws
        }

        using (proc)
        {
            /* Both pipes are read at once: node waits when one is full, and a Windows pipe holds less than this harness prints. */
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            Assert.True(proc.WaitForExit(30000), "the security list harness did not finish in 30 s");
            Assert.True(proc.ExitCode == 0, "the security list harness failed: " + error.GetAwaiter().GetResult());
            return JsonDocument.Parse(output.Split('\n')[0]).RootElement.Clone();
        }
    }

    /// <summary>#13246: one 55 character name must not set the width of its column, and the cell's text, which Copy and the filters read, stays whole.</summary>
    [Fact]
    public void ALongSettingName_CanBreak_AndStaysWhole()
    {
        var r = RunPage();
        var name = r.GetProperty("longName").GetString()!;
        var cells = r.GetProperty("nameCells").EnumerateArray().ToArray();

        Assert.Equal(2, cells.Length);
        Assert.All(cells, cell =>
        {
            Assert.Equal(name, cell.GetProperty("text").GetString());
            Assert.True(cell.GetProperty("wraps").GetBoolean());
            Assert.All(cell.GetProperty("pieces").EnumerateArray(), piece => Assert.InRange(piece.GetString()!.Length, 1, 12));
        });
    }

    [Fact]
    public void TheWebPage_WritesTheSameWords()
    {
        var r = RunPage();
        var states = r.GetProperty("states").EnumerateArray().ToArray();
        Assert.Equal(new[] { "OK", "Review", "Warning", "Not visible", "Does not apply" }, states.Select(s => s.GetProperty("state").GetString()));
        Assert.Equal(new[] { "Healthy", "Warning", "Warning", "Unknown", "Unknown" }, states.Select(s => s.GetProperty("sev").GetString()));
        Assert.Equal(new[] { "0", "0", "0", "", "" }, states.Select(s => s.GetProperty("found").GetString()));
        Assert.Contains("a, b, c and 57 more", r.GetProperty("more").GetString()!, StringComparison.Ordinal);
        Assert.Contains("line 91 host all from 10.0.0.0/8", r.GetProperty("rule").GetString()!, StringComparison.Ordinal);
        var longText = r.GetProperty("long").GetString();
        Assert.All(r.GetProperty("longCells").EnumerateArray(), cell =>
        {
            Assert.True(cell.GetProperty("clamped").GetBoolean());
            Assert.True(cell.GetProperty("opens").GetBoolean());
            Assert.StartsWith(longText!, cell.GetProperty("copied").GetString(), StringComparison.Ordinal);
        });
        Assert.Equal(4, r.GetProperty("middleCells").GetArrayLength());
        Assert.All(r.GetProperty("middleCells").EnumerateArray(), cell => Assert.True(cell.GetProperty("opens").GetBoolean()));
        foreach (var part in new[] { "text", "copied" })
        {
            Assert.Matches("^It means this\\..*a, b.*Do that\\.$", r.GetProperty("warningCell").GetProperty(part).GetString());
            Assert.Equal("", r.GetProperty("okCell").GetProperty(part).GetString());
        }

        Assert.Equal("Grant EXECUTE.", r.GetProperty("hidden").GetString());
        Assert.Equal("", r.GetProperty("ok").GetString());
        Assert.Equal("open-42", r.GetProperty("okOpen").GetString());
        Assert.Equal("Unknown", r.GetProperty("oldSev").GetString());
        Assert.NotEqual("OK", r.GetProperty("oldState").GetString());
        Assert.Equal("captured_at", r.GetProperty("lastColumn").GetString());
        Assert.Contains("not yet line", r.GetProperty("noRun").GetString()!, StringComparison.Ordinal);
        Assert.Contains("failed line", r.GetProperty("failedRun").GetString()!, StringComparison.Ordinal);
        Assert.Contains("boom-42", r.GetProperty("failedRun").GetString()!, StringComparison.Ordinal);
        Assert.DoesNotContain("not yet line", r.GetProperty("failedRun").GetString()! + r.GetProperty("noReason").GetString(), StringComparison.Ordinal);
        Assert.Equal(PgSecurityCheckText.NotReadShort(["a", "b", "c", "d", "e"]), r.GetProperty("notRead").GetString());
        Assert.Equal(JsonValueKind.Null, r.GetProperty("allRead").ValueKind);
    }
}
