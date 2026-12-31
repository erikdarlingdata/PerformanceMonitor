/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>#12809: the words the web page writes for a PostgreSQL schema change, run as shipped in <c>pg-config.js</c> under
/// Node (skipped when Node is not installed).</summary>
public sealed class PgSchemaChangesPageTests
{
    private static JsonElement Run()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "pg-schema-changes-harness.mjs"));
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
            /* Both pipes are read at once: node waits when one is full, and a Windows pipe holds 4 KB (#13223). */
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            Assert.True(proc.WaitForExit(30000), "the schema changes harness did not finish in 30 s");
            Assert.True(proc.ExitCode == 0, "the schema changes harness failed: " + error.GetAwaiter().GetResult());
            return JsonDocument.Parse(output.Split('\n')[0]).RootElement.Clone();
        }
    }

    private static string[] Strings(JsonElement list) => list.EnumerateArray().Select(e => e.GetString()!).ToArray();

    [Fact]
    public void EachChange_NamesItsKindAndItsObject()
    {
        var r = Run();

        Assert.Equal(new[] { "Created", "Altered", "Renamed", "Dropped", "Partitions changed", "Size jump", "Not all listed" }, Strings(r.GetProperty("kinds")));
        Assert.Equal(new[] { "index public.orders_pkey on public.orders", "materialized view public.totals", "role app", "" }, Strings(r.GetProperty("objects")));
    }

    [Fact]
    public void WhatChanged_WritesEachPartOfTheDetail_InOrder()
    {
        var r = Run();
        string Line(string name) => r.GetProperty(name).GetString()!;

        Assert.Equal("was public.old_name", Line("previous"));
        Assert.Equal("dropped and created again", Line("recreated"));
        Assert.Equal("added a, b, removed c", Line("columns"));
        Assert.Equal("amount type integer to bigint, note default none to 'x', column a renamed to b", Line("changed"));
        Assert.Equal("owner app to admin, row security false to none", Line("properties"));
        Assert.Equal("g default changed, partition key changed", Line("unstored"));
        Assert.Equal("body changed", Line("body"));
        Assert.Equal("2 indexes, 1 constraint, 3 triggers", Line("counts"));
        Assert.Equal("3 partitions added (p1, p2, p3)", Line("partitionsNamed"));
        Assert.Equal("25 partitions dropped (p1, p2 and 23 more)", Line("partitionsMore"));
        Assert.Equal("1 partition added (p1), 2 partitions dropped (p2, p3)", Line("partitionsBoth"));
        Assert.Equal("1.2 GB to 3.4 GB", Line("bytes"));
        Assert.Equal("120 more changes", Line("notListed"));
        Assert.Equal("was public.old_name, dropped and created again, added a, body changed", Line("ordered"));
        Assert.Equal("", Line("nothing"));
    }
}
