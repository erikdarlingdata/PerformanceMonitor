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
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3198: <c>default_trace_events.event_time</c> is the monitored server's LOCAL wall clock, and every read
/// that returns or bounds it has to de-skew it to naive UTC first. Four of the five annotation sources call
/// their event column <c>event_time</c> too and are UTC, so the frame is declared per source. These tests
/// check that the compose compiler acts on the declaration.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class ServerLocalReadFrameDisciplineTests
{
    /// <summary>
    /// The compiler acts on the declaration: a server-local source both RETURNS and BOUNDS the de-skewed
    /// expression, and a UTC source is left alone. Both halves matter — bounding on the de-skewed value while
    /// returning the raw one is the exact half-fix #3198 reported, and it looks correct from the filter's
    /// side because the row SELECTION is right either way.
    /// </summary>
    [Fact]
    public void CompiledAnnotationSql_DeSkewsExactlyTheServerLocalSources()
    {
        foreach (var source in MeasureCatalog.AnnotationSources)
        {
            var sql = CompiledAnnotation(source.Key);
            var deSkewed = $"f.{source.TimeColumn} - make_interval(mins => COALESCE(o.utc_offset_minutes, 0))";
            var bare = $"f.{source.TimeColumn}";

            if (source.Frame == AnnotationClockFrame.ServerLocal)
            {
                Assert.Contains($"{deSkewed} AS ts", sql, StringComparison.Ordinal);
                Assert.Contains($"{deSkewed} >= $1", sql, StringComparison.Ordinal);
                Assert.Contains($"{deSkewed} <= $2", sql, StringComparison.Ordinal);
                /* The per-server join, not one scalar for the whole overlay: a panel routinely spans servers
                   at different offsets, and a single offset would de-skew all of them by one of them. The
                   join is on the row's own local time as well (#4821), so each row takes the offset in force
                   on its own date. */
                Assert.Contains("AS o(server_name, local_from, local_to, utc_offset_minutes)", sql, StringComparison.Ordinal);
                Assert.Contains("LEFT JOIN", sql, StringComparison.Ordinal);
                /* No bare occurrence survives anywhere — projection or bound. */
                Assert.DoesNotContain($"{bare} AS ts", sql, StringComparison.Ordinal);
                Assert.DoesNotContain($"{bare} >= $1", sql, StringComparison.Ordinal);
                Assert.DoesNotContain($"{bare} <= $2", sql, StringComparison.Ordinal);
            }
            else
            {
                Assert.Contains($"{bare} AS ts", sql, StringComparison.Ordinal);
                Assert.Contains($"{bare} >= $1", sql, StringComparison.Ordinal);
                Assert.Contains($"{bare} <= $2", sql, StringComparison.Ordinal);
                Assert.DoesNotContain("make_interval", sql, StringComparison.Ordinal);
                Assert.DoesNotContain("utc_offset_minutes", sql, StringComparison.Ordinal);
            }

            /* Unchanged by the de-skew: the join's stretches are bound AFTER the window and server binds, so
               those keep their ordinals, and every identifier in the join is a compiler constant. */
            Assert.DoesNotContain("config.", sql, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The server clock read is scoped by the panel's own server array when it has one, and unscoped when it
    /// does not. <c>server_properties</c> is indexed <c>(server_id, collection_time)</c>, so that read's
    /// <c>DISTINCT ON (server_name)</c> sort has no index to ride and would otherwise sort the whole fleet's
    /// retained offset history on every run of a server-scoped panel.
    ///
    /// <para>The annotation query itself binds the server list ONCE, as <c>$3</c>, and the per-server offset
    /// stretches after it (#4821). Asserted as the parameter COUNT as well as the predicate, because binding
    /// the list a second time would work, would look right here, and would silently shift the ordinals every
    /// other assertion in <c>DarlingComposeTests</c> depends on.</para>
    /// </summary>
    [Fact]
    public void CompiledAnnotationSql_ScopesTheServerClockRead_ToThePanelsOwnServerArray()
    {
        var serverLocal = MeasureCatalog.AnnotationSources
            .Single(a => a.Frame == AnnotationClockFrame.ServerLocal).Key;
        var servers = new[] { "SERVER-A", "SERVER-B" };

        var clockRead = ComposeCompiler.CompileServerClockRead(RunContext(servers));
        Assert.Contains("AND   server_id = ANY(ARRAY(SELECT reg.server_id FROM collect.servers AS reg WHERE reg.server_name = ANY($1)))", clockRead.Sql, StringComparison.Ordinal);
        Assert.Single(clockRead.Parameters);

        var scoped = CompiledAnnotation(serverLocal, servers);
        Assert.Contains("f.server_id = ANY(ARRAY(SELECT reg.server_id FROM collect.servers AS reg WHERE reg.server_name = ANY($3)))", scoped.Sql, StringComparison.Ordinal);
        /* #5525: the id list is resolved from the names inside the SQL, so the scope spells ANY( twice and still binds the names once. */
        Assert.Equal(2, Regex.Matches(scoped.Sql, @"ANY\(").Count);
        Assert.Single(Regex.Matches(scoped.Sql, @"\$3(?!\d)"));
        Assert.Equal(7, scoped.Parameters.Count);
        Assert.DoesNotContain("SERVER-A", scoped.Sql, StringComparison.Ordinal);

        /* A fleet-wide panel names no servers: the clock read covers the whole relation, and the annotation
           query binds the window and the stretches only. */
        Assert.DoesNotContain("ANY(", ComposeCompiler.CompileServerClockRead(RunContext(null)).Sql, StringComparison.Ordinal);
        var fleet = CompiledAnnotation(serverLocal, null);
        Assert.DoesNotContain("server_name = ANY", fleet.Sql, StringComparison.Ordinal);
        Assert.Equal(6, fleet.Parameters.Count);
    }

    /* ───────────────────────── plumbing ───────────────────────── */

    private static string CompiledAnnotation(string key) => CompiledAnnotation(key, null).Sql;

    private static ComposeCompiled CompiledAnnotation(string key, IReadOnlyList<string>? servers)
    {
        var json = "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\","
            + "\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":[\"" + key + "\"]}";
        var (plan, error) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(json)!, Array.Empty<string>());
        Assert.True(error is null, error);
        Assert.NotNull(plan);

        var compiled = ComposeCompiler.CompileAnnotations(plan!, RunContext(servers), ComposeCompiler.NoServerClocks);

        return Assert.Single(compiled).Compiled;
    }

    private static ComposeRunContext RunContext(IReadOnlyList<string>? servers)
    {
        var start = new DateTime(2026, 7, 18, 0, 0, 0, DateTimeKind.Utc);
        var end = new DateTime(2026, 7, 18, 6, 0, 0, DateTimeKind.Utc);

        return new ComposeRunContext(servers, start, end, ComposeRunContext.NoVariables, RollupAvailability.All, end, RollupCoverage.Unknown);
    }

    /// <summary>Comment spans out, string literals kept — the SQL under test IS a verbatim literal, and this
    /// codebase carries its reasoning in comments that name the very tokens matched here.</summary>
    private static string WithoutComments(string text)
    {
        var withoutBlocks = Regex.Replace(text, @"/\*.*?\*/", " ", RegexOptions.Singleline);
        var withoutSlashes = Regex.Replace(withoutBlocks, @"//[^\r\n]*", " ");

        return Regex.Replace(withoutSlashes, @"--[^\r\n]*", " ");
    }

    private static IEnumerable<string> ProductionSourceFiles()
    {
        foreach (var root in new[] { RepoPath("Darling"), RepoPath("Lite") })
        {
            foreach (var path in Directory.EnumerateFiles(root, "*.cs", SearchOption.AllDirectories))
            {
                if (Segments(path).Any(s =>
                        string.Equals(s, "bin", StringComparison.Ordinal)
                        || string.Equals(s, "obj", StringComparison.Ordinal)
                        || string.Equals(s, "Darling.Tests", StringComparison.Ordinal)
                        || string.Equals(s, "Lite.Tests", StringComparison.Ordinal)))
                {
                    continue;
                }

                yield return path;
            }
        }
    }

    private static IEnumerable<string> Segments(string path) =>
        path.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);

    private static string Relative(string absolute) =>
        Path.GetRelativePath(RepoPath("."), absolute).Replace(Path.DirectorySeparatorChar, '/');

    private static string RepoPath(string relative, [CallerFilePath] string thisFile = "")
    {
        /* This file lives at <repo>/Darling/Darling.Tests/, so the repo root is two levels up. */
        var repoRoot = Path.GetFullPath(Path.Combine(Path.GetDirectoryName(thisFile)!, "..", ".."));
        return Path.GetFullPath(Path.Combine(repoRoot, relative.Replace('/', Path.DirectorySeparatorChar)));
    }
}
