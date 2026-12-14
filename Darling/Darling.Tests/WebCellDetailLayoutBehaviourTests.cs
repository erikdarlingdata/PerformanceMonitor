/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.RegularExpressions;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// A grid cell that opens a row's explanation (<c>details.disclosure.cell-detail</c>, #6154) sat about 4 px lower than the plain cells
/// beside it, because <c>.panel .disclosure { margin-top: 0.6rem }</c> (written for a disclosure under a panel) also matched it (#7482).
/// The first two tests resolve the shipped stylesheet's cascade for the element as the page builds it. The third runs the shipped table
/// script under Node (<c>web-cell-detail-harness.mjs</c>): opening a cell's detail scrolls it into view, because in a right-hand column
/// of a grid that scrolls sideways the opened text ran past the grid's edge. Skipped when Node is not installed.
/// </summary>
public sealed class WebCellDetailLayoutBehaviourTests
{
    // One element of the page, root first: tag and classes. The page is section.panel > div.table-wrap > table.data > tbody > tr > td > details.
    private sealed record El(string Tag, params string[] Classes);




    private static readonly Regex Compound = new(@"^([a-zA-Z][a-zA-Z0-9]*)?((?:\.[A-Za-z0-9_-]+)*)$", RegexOptions.Compiled);


    private static bool Matches(string compound, El e)
    {
        var m = Compound.Match(compound);
        if (m.Groups[1].Success && !string.Equals(m.Groups[1].Value, e.Tag, StringComparison.OrdinalIgnoreCase)) return false;
        return m.Groups[2].Value.Split('.', StringSplitOptions.RemoveEmptyEntries).All(c => e.Classes.Contains(c));
    }

    private static bool Matches(string[] sel, int ti, El[] chain, int ci)
    {
        if (!Matches(sel[ti], chain[ci])) return false;
        if (ti == 0) return true;
        if (sel[ti - 1] == ">") return ci > 0 && Matches(sel, ti - 2, chain, ci - 1);
        for (var k = ci - 1; k >= 0; k--)
        {
            if (Matches(sel, ti - 1, chain, k)) return true;
        }

        return false;
    }






    private static JsonElement Run()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-cell-detail-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped table script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the cell detail harness did not finish in 20 s");
            }

            Assert.True(proc.ExitCode == 0, "the cell detail harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n')[0]);
            return doc.RootElement.Clone();
        }
    }

    [Fact]
    public void OpeningACellDetail_ScrollsItIntoView_AndClosingItDoesNot()
    {
        var r = Run();
        Assert.Equal(1, r.GetProperty("detailBoxes").GetInt32());
        Assert.True(r.GetProperty("isCellDetail").GetBoolean());
        Assert.Equal(0, r.GetProperty("scrollsWhenClosed").GetInt32());
        Assert.Equal(1, r.GetProperty("scrollsWhenOpened").GetInt32());
        var args = r.GetProperty("scrollArgs");
        Assert.Equal("nearest", args.GetProperty("inline").GetString());
        Assert.Equal("nearest", args.GetProperty("block").GetString());
    }
}
