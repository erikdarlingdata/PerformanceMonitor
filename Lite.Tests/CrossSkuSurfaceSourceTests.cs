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
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using PerformanceMonitor.Alerting;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// The cross-SKU source-scan pins of the <c>get_collection_health</c> parity families (#3013's
/// <c>alert_read_health</c> block, #3453's <c>service</c> block), gathered into ONE file that BOTH test
/// projects compile: <c>Lite.Tests</c> by its default glob, <c>Darling.Tests</c> through a linked
/// <c>Compile</c> item (#3938).
///
/// <para><b>Why the move.</b> Every fact here reads source text from both SKUs' files and touches no Lite,
/// DuckDB or WPF type, yet while they lived in <c>Lite.Tests</c> they could only execute in CI's Windows
/// <c>build</c> job, because that project references the WPF app and cannot be built or run on a Mac. So a
/// Darling-side change that broke one of them (a field added to one SKU's block, a description edited on one
/// side, a fleet-scoped read added to the Darling evaluator) went red for the first time in CI, on lanes cut
/// from a Mac. Linked, the same bytes run in <c>Darling.Tests</c> too, where a local harness reaches them.</para>
///
/// <para><b>Why a link and not a mirror.</b> One file is one authority: there is no second copy to drift and
/// therefore no parity pin to keep the copies honest, which is the argument <c>CSharpSourceWalker.cs</c>'s
/// link the other way already made. The facts' names and assertions moved here byte-for-byte from
/// <c>AlertReadFailureSurfaceTests</c> and <c>ServiceBuildSurfaceTests</c>; what stayed behind in those two
/// classes is exactly the set that needs a Lite type or reads only Lite's own source.</para>
///
/// <para><b>What a linked file may use.</b> Only what both projects carry: the BCL, xunit, and the shared
/// <c>PerformanceMonitor.Alerting</c> library. No helper from either test project, no <c>cref</c> to a class
/// only one of them compiles, and a repo root found by walking up from this file's OWN path — which is the
/// same path whichever project compiles it. The namespace stays <c>Lite.Tests</c> in both assemblies, the
/// way the walker keeps <c>Darling.Tests</c> when Lite compiles it.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class CrossSkuSurfaceSourceTests
{
    /// <summary>
    /// Every file in the tree that DEFINES a <c>get_collection_health</c> MCP tool. Discovered rather than
    /// listed: a positive check over the two files this change touched would confirm its own work and see
    /// nothing else, which is how two older sites survived a parity sweep earlier in this backlog.
    /// </summary>
    private static IReadOnlyList<string> CollectionHealthToolFiles()
    {
        var root = RepoRoot();

        var found = Directory
            .EnumerateFiles(root, "*.cs", SearchOption.AllDirectories)
            .Where(p => !p.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                     && !p.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                     && !p.Contains($"{Path.DirectorySeparatorChar}deprecated{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                     && !p.Contains($"{Path.DirectorySeparatorChar}.git{Path.DirectorySeparatorChar}", StringComparison.Ordinal))
            .Where(p => File.ReadAllText(p).Contains(
                "[McpServerTool(Name = \"get_collection_health\")", StringComparison.Ordinal))
            .OrderBy(p => p, StringComparer.Ordinal)
            .ToList();

        /* The control for the sweep above, through the identical enumeration: it must find MORE than one
           file, or the whole-tree walk is silently reading nothing and every assertion built on it is
           vacuous. Two is today's answer and the count is asserted at the call site; this is the floor. */
        Assert.True(
            found.Count >= 2,
            $"the whole-tree walk for get_collection_health tool definitions found {found.Count} file(s) "
            + "under " + root + " — a walk that reaches one file or none cannot make a parity claim");

        return found;
    }

    [Fact]
    public void BothSkusBlocks_CarryTheIdenticalFieldSet_AndEveryFieldOfTheReading()
    {
        /* The parity claim proper. Compared as SETS of field names extracted from each SKU's own
           initializer, so a field added to one and forgotten on the other fails here — and cross-checked
           against the Reading record by REFLECTION, so a field added to the record and rendered by neither
           SKU also fails. Two directions, because a payload nobody renders and a payload one SKU renders
           are different defects with the same cause. */
        var fieldsBySku = CollectionHealthToolFiles()
            .ToDictionary(
                f => Path.GetFileName(f),
                f => AlertReadFieldNames(File.ReadAllText(f)),
                StringComparer.Ordinal);

        var sets = fieldsBySku.Values.ToList();
        Assert.Equal(2, sets.Count);
        Assert.Equal(sets[0], sets[1]);

        var rendered = sets[0];

        /* Reflected off the record so a seventh member cannot be added without a surface for it. */
        var readingMembers = typeof(AlertReadFailureCounter.Reading)
            .GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Select(p => p.Name)
            .Where(n => n != "EqualityContract")
            .ToList();

        Assert.Equal(16, readingMembers.Count);

        /* Sixteen from the record plus the two composed values. The record's members are three failure
           counts and three newest-failure trios, the pass denominator, counting_since, and #3848's two
           retry counts — so the set below reads as five groups: this server's, the fleet-scoped
           conditions', the instance-wide newest, the two figures that frame them, and the retry pair.

           The retry pair carries no stamp, read name or elapsed, unlike each failure count, and that
           asymmetry is asserted by this exact-set equality rather than merely stated: a trio added for it
           would red here. It exists because those three date and attribute a condition that went BLIND,
           and a retried read did not — it was judged on evidence that arrived late. */
        Assert.Equal(18, rendered.Count);
        Assert.Equal(
            new[]
            {
                "counting_since", "finding", "fleet_last_failure_at", "fleet_last_failure_elapsed_ms",
                "fleet_last_failure_read", "fleet_read_failures", "instance_last_failure_at",
                "instance_last_failure_elapsed_ms", "instance_last_failure_read",
                "instance_read_failures", "instance_retried_reads", "last_failure_at",
                "last_failure_elapsed_ms", "last_failure_read", "note", "retried_reads",
                "server_alert_passes", "server_read_failures",
            },
            rendered.OrderBy(f => f, StringComparer.Ordinal).ToArray());
    }

    [Fact]
    public void EverySkusCollectionHealthTool_CarriesTheServiceBlock_WithTheIdenticalFieldSet()
    {
        /* Same shape as the #3013 census one file over: extracted from each SKU's own initializer and
           compared as SETS, so a field added to one SKU and forgotten on the other fails here rather than
           shipping as a payload-shape fork of one tool. */
        var files = CollectionHealthToolFiles();

        Assert.Equal(2, files.Count);

        var sets = files
            .Select(f => ServiceFieldNames(File.ReadAllText(f)))
            .ToList();

        Assert.Equal(sets[0], sets[1]);

        /* Three facts and deliberately no more: what build (version), since when (started_at), and what
           the build expects of its store (compiled_schema_version). A fourth field arriving here should
           have to argue for itself the way these three did in #3453. */
        Assert.Equal(
            new[] { "compiled_schema_version", "started_at", "version" },
            sets[0].ToArray());
    }

    /* ---------------- helpers ---------------- */

    /// <summary>The field names inside a tool's <c>alert_read_health = new { … }</c> initializer.</summary>
    private static SortedSet<string> AlertReadFieldNames(string source)
    {
        /* #12805: Darling builds the block in a method its command shares; Lite builds it in place. */
        var at = source.IndexOf("AlertReadHealthBlock(AlertReadFailureCounter.Reading", StringComparison.Ordinal);
        if (at < 0) at = source.IndexOf("alert_read_health = new", StringComparison.Ordinal);
        Assert.True(at > 0, "a get_collection_health tool no longer builds an alert_read_health block");

        var open = source.IndexOf('{', at);
        Assert.True(open > 0, "alert_read_health has no initializer");

        var depth = 0;
        var end = -1;
        for (var i = open; i < source.Length; i++)
        {
            if (source[i] == '{')
            {
                depth++;
            }
            else if (source[i] == '}')
            {
                depth--;
                if (depth == 0)
                {
                    end = i;
                    break;
                }
            }
        }

        Assert.True(end > open, "alert_read_health's initializer never closes");

        var body = source[open..end];

        /* Assignments only, and only at the initializer's own level — the block contains explanatory
           comments with '=' in prose, so the pattern requires an identifier at the start of a line. */
        var names = new SortedSet<string>(StringComparer.Ordinal);
        foreach (Match m in Regex.Matches(body, @"^\s*([a-z_][a-z0-9_]*)\s*=\s*[^=]", RegexOptions.Multiline))
        {
            names.Add(m.Groups[1].Value);
        }

        Assert.True(names.Count > 0, "no fields were extracted from an alert_read_health block");

        return names;
    }

    /// <summary>The field names inside a tool's <c>service = new { … }</c> initializer, extracted the way
    /// the sibling census extracts <c>alert_read_health</c>'s: brace-balanced from the initializer's own
    /// opening, assignments matched only at line starts so prose in comments cannot join the set.</summary>
    private static SortedSet<string> ServiceFieldNames(string source)
    {
        var at = source.IndexOf("service = new", StringComparison.Ordinal);
        Assert.True(at > 0, "a get_collection_health tool no longer builds a service block");

        var open = source.IndexOf('{', at);
        Assert.True(open > 0, "the service block has no initializer");

        var depth = 0;
        var end = -1;
        for (var i = open; i < source.Length; i++)
        {
            if (source[i] == '{')
            {
                depth++;
            }
            else if (source[i] == '}')
            {
                depth--;
                if (depth == 0)
                {
                    end = i;
                    break;
                }
            }
        }

        Assert.True(end > open, "the service block's initializer never closes");

        var body = source[open..end];

        var names = new SortedSet<string>(StringComparer.Ordinal);
        foreach (Match m in Regex.Matches(body, @"^\s*([a-z_][a-z0-9_]*)\s*=\s*[^=]", RegexOptions.Multiline))
        {
            names.Add(m.Groups[1].Value);
        }

        Assert.True(names.Count > 0, "no fields were extracted from a service block");

        return names;
    }

    private static string RepoRoot([CallerFilePath] string thisFile = "")
    {
        var dir = Path.GetDirectoryName(thisFile)!;
        while (dir is not null
               && !File.Exists(Path.Combine(dir, "PerformanceMonitor.sln"))
               && !Directory.Exists(Path.Combine(dir, ".git")))
        {
            dir = Path.GetDirectoryName(dir);
        }

        Assert.NotNull(dir);
        return dir!;
    }
}
