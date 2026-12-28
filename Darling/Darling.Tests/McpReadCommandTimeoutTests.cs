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
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Every command on this project's MCP and web READ surface must carry an EXPLICIT deadline (#2874).
/// All 125 of them ran on Npgsql's undocumented 30 s default — a value nobody chose, and the defect class
/// behind three production failures (#2810, #2871, #2796): exceeding the ceiling surfaces as
/// <c>Exception while reading from stream</c>, which reads as a network fault rather than a deadline.
///
/// <para><b>Scope: <c>Mcp/</c> recursively, plus two named files.</b> Not the whole project, and that is
/// deliberate rather than shy. <c>.Service</c> carries roughly fifteen budget regimes over about 200 untimed
/// sites and is being swept in five groups; a project-wide glob here would claim regimes this file has not
/// derived and would collide with the sibling groups' pins. <c>Mcp/</c> is globbed because the whole
/// directory IS this surface, so a reader added there is covered the day it appears. The two top-level files
/// are NAMED because the project root is shared with four other groups: <c>CustomViewStore</c> is the
/// persistence both surfaces write through, and <c>DarlingWebEndpoints</c> holds the composed-query runner
/// that the MCP <c>run_custom_view_panel</c> tool and the web <c>/api/compose/run</c> endpoint share.</para>
///
/// <para><b>What this pin has that the landed ones did not need: a store-vs-target claim.</b>
/// <c>.Storage</c> and <c>.Viewer</c> are Npgsql-STORE-only projects, so "every command sets a deadline"
/// was the whole invariant there. <c>.Service</c> also builds commands against MONITORED targets —
/// <c>DarlingCollectorRunner</c> delegates to <c>ITargetProvider.CreateCommand(plan, connection,
/// commandTimeoutSeconds)</c>, where the deadline is THREADED as a parameter and is stronger than any
/// constant, and <c>Targets/HypotheticalIndexExperiment</c> builds transaction-scoped commands against a
/// monitored PostgreSQL target under its own <c>SET LOCAL statement_timeout</c>. Both are other groups'
/// territory, and both would be flagged as offenders by a directory-scoped sweep that could not tell a store
/// command from a target one. Every site in THIS scope was classified by hand and each is a store command,
/// which is what makes one store-derived constant correct for them; the receiver allowlist in
/// <see cref="EveryCommandInScope_IsBuiltAgainstTheStore_NotAMonitoredTarget"/> is that classification
/// written down, so a future target command here fails rather than silently inheriting a store bound.</para>
///
/// <para><b>Values are pinned as BANDS and RELATIONS, never as equalities</b> — the <c>.Viewer</c> pin's
/// precedent. Each band encodes the reasoning that produced the number, so a re-derivation inside it is free
/// and a drift out of it has to argue with the derivation on <see cref="McpCommandDeadlines"/>.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class McpReadCommandTimeoutTests
{
    /// <summary>
    /// Both ways a command is constructed in this codebase — <c>new NpgsqlCommand(</c> and
    /// <c>.CreateCommand(</c>. The second is the shape #2874's original census missed entirely, and here it
    /// is 122 of the 126 sites — 125 that inherited the default plus the deadline resolver's own read,
    /// which this change adds and which is a shipped-shape read like any other.
    ///
    /// <para><b>The type name may be QUALIFIED, which every regex in this sweep so far could not see.</b>
    /// Found by a red-first variant of this pin whose planted offender came back GREEN: a scan for
    /// <c>new NpgsqlCommand(</c> does not match <c>new Npgsql.NpgsqlCommand(</c>. The form occurs exactly
    /// once in the repo — <c>DarlingWorker.cs</c>'s <c>pg_stat_statements</c> text fetch, which is a
    /// MONITORED-TARGET command and already carries its own 60 s, so the blind spot has no defect behind it
    /// today and the untimed census is unaffected. It is closed here anyway, because declining to close a
    /// shape a census demonstrably cannot see would be this issue's own mistake in miniature — it changes
    /// no count in this scope, which has none of them.</para>
    /// </summary>
    private static readonly Regex s_commandCtor = new(
        @"new (?:Npgsql\.)?NpgsqlCommand\s*\(|\.CreateCommand\s*\(",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// The bare value regex, kept for the RAW-SPAN witnesses only.
    ///
    /// <para>It is no longer the production judgement — that is
    /// <see cref="CommandDeadlineScanner.SetsAnExplicitDeadline"/>, which #2938 extracted and every pin in
    /// #2874 now routes through. What is left needs a rule that can be pointed at an arbitrary SPAN rather
    /// than at an offset into stripped source, because two fixtures here exist to demonstrate that a span
    /// cut from RAW text reads a commented deadline as a real one:
    /// <see cref="TheScanner_JudgesTheSiteItself_NotItsNeighbours"/>'s second assertion and
    /// <see cref="AValueSpanCutFromRawText_ReadsACommentedDeadlineAsADeadline"/>. The scanner cannot express
    /// that comparison — its contract is stripped source, which is the whole point of it — so replacing this
    /// with a scanner call there would delete the demonstration rather than share it.</para>
    /// </summary>
    private static readonly Regex s_setsTimeout = new(
        @"CommandTimeout\s*=",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// A <c>CreateCommand</c> handed over as a METHOD GROUP rather than called — invisible to
    /// <see cref="s_commandCtor"/> because no <c>(</c> follows it. Absent from <c>.Service</c> at every
    /// commit measured, and pinned here so it stays absent: it cost <c>.Viewer</c> one site (#2901) and
    /// <c>.Analysis</c> two (#2909), each of which read as clean while inheriting the default.
    /// </summary>
    private static readonly Regex s_commandFactoryHandoff = new(
        @"\.CreateCommand\s*[,);]",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// The FOURTH construction shape, which no landed pin can see: a COPY writer.
    /// <c>NpgsqlBinaryImporter</c> has its own settable <c>Timeout</c>, initialised from the connection's
    /// <c>CommandTimeout</c>, so an importer inherits the same undocumented 30 s — and there is no
    /// <c>NpgsqlCommand</c> and no <c>.CreateCommand</c> for either census regex to match. The project's four
    /// live ones are all in the collection sweep and belong to that group; this scope has none, and the
    /// assertion is what makes that a checked fact rather than an assumption.
    /// </summary>
    private static readonly Regex s_binaryImporter = new(
        @"BeginBinaryImportAsync\s*\(",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// The STORE receivers, and only these. <c>postgres</c> is the <c>NpgsqlDataSource</c> the MCP host and
    /// the web host inject into every reader and tool; <c>_dataSource</c> is <see cref="CustomViewStore"/>'s
    /// field; <c>workMemScope</c> is the short transaction <c>CollectionHealthRollupSupport.OpenWorkMemReadAsync(postgres, ...)</c> opens on a store connection for a read that needs a larger work_mem (#8570); <c>parallelScope</c> is the same kind of short transaction from <c>OpenParallelTupleCostReadAsync</c>, which lowers <c>parallel_tuple_cost</c> and leaves work_mem alone, for the Top Queries hourly read (#10111); <c>owner</c> is the store owner pool from <c>StoreOwnerSource</c>, never a monitored target; <c>connection</c> is a connection opened from one of those two by
    /// <c>postgres.OpenConnectionAsync</c>, asserted per file below.
    ///
    /// <para>A monitored-TARGET command matches none of these: the provider form carries a plan, a
    /// <c>DbConnection</c> and a threaded timeout, and the HypoPG form carries a transaction. That is the
    /// distinction this group's pin has to encode and the earlier ones did not.</para>
    ///
    /// <para><b>Each receiver is word-boundaried, and the boundary guards the direction that matters.</b>
    /// Without it, <c>targetPostgres.CreateCommand(</c> matches <c>postgres\.CreateCommand</c> as a
    /// substring, so a monitored-target command on any variable whose name ENDS in the receiver's name
    /// would be waved through as a store command — a false ACCEPT in exactly the guard that exists to stop
    /// one. The mirror case is safe by construction: an unrecognised receiver like <c>oldConnection</c>
    /// fails asking for a decision, which is the direction a guard should err in.</para>
    /// </summary>
    private static readonly Regex s_storeReceiver = new(
        @"(?<![A-Za-z0-9_])(?:postgres|_dataSource|owner|workMemScope|parallelScope)\.CreateCommand\s*\("
        + @"|new (?:Npgsql\.)?NpgsqlCommand\s*\([A-Za-z_][A-Za-z0-9_.]*\s*,\s*(?<![A-Za-z0-9_])connection\s*(?:,\s*[A-Za-z_][A-Za-z0-9_]*\s*)?\)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// The two-statement window from a construction, with comments and literal TEXT blanked.
    ///
    /// <para><b>Blanked, and the witness below is why.</b> <see cref="CSharpSourceWalker.StatementSpanFrom"/>
    /// cuts from the text it is HANDED, and every scan here finds its sites in the stripped text — so a
    /// value regex matched over a RAW span reads a comment inside the window that happens to spell the
    /// deadline as the deadline itself, and an untimed command reads as correctly timed. That is the
    /// dangerous direction, and it is not hypothetical here: the two-statement window exists for the
    /// <c>CreateCommand</c> shape, whose deadline is the statement AFTER the construction, and this
    /// codebase's style actively encourages an explanatory comment in exactly that gap.</para>
    ///
    /// <para>The walk is already literal-aware and the stripper preserves LENGTH, so taking the same
    /// offsets out of the stripped text costs nothing. Every value target in this file is CODE — an
    /// assignment to <c>CommandTimeout</c> or to an importer's <c>Timeout</c> — and a command deadline can
    /// never legitimately live inside a string literal, so no scan here needs the raw text.</para>
    /// </summary>
    private static string StatementSpan(string text, int index) =>
        CSharpSourceWalker.StatementSpanFrom(CSharpSourceWalker.StripCommentsAndStrings(text), index, statements: 2);

    [Fact]
    public void EveryMcpAndWebReadCommand_SetsAnExplicitDeadline()
    {
        var offenders = new List<string>();
        var total = 0;

        foreach (var path in ReadSurfaceSources())
        {
            var text = RepoFile.ReadRepoFile(path);
            var code = CSharpSourceWalker.StripCommentsAndStrings(text);

            foreach (Match ctor in s_commandCtor.Matches(code))
            {
                total++;

                /* The SHARED judgement (#2938), whose contract is already-STRIPPED source plus an offset
                   into it — exactly what `code` and `ctor.Index` are, so the strip this file argued for
                   is what the scanner reads. It asks the question in two halves: an initializer is read
                   from the CONSTRUCTION span, so an untimed command directly ahead of a timed one cannot
                   borrow the FOLLOWING construction's initializer, and an assignment is qualified by the
                   name the construction is bound to, so a sibling's `other.CommandTimeout = …` in the
                   same two-statement window cannot certify a site that set nothing itself. Both are
                   stricter than the bare value regex this used to apply, and neither moves a verdict on
                   today's tree — every site is certified by the name-qualified assignment half. */
                if (!CommandDeadlineScanner.SetsAnExplicitDeadline(code, ctor.Index))
                {
                    var line = text.Take(ctor.Index).Count(c => c == '\n') + 1;
                    offenders.Add($"{Path.GetFileName(path)}:{line}");
                }
            }
        }

        /* 126 sites at the time this pin landed — the 125 that inherited Npgsql's default plus the
           deadline resolver's own read. The floor guards against the sweep silently reading an
           empty or wrong directory, not against refactors that change the count. */
        Assert.True(total >= 100, $"the read-surface scan matched only {total} command constructions — the sweep is not reading the project");

        Assert.True(
            offenders.Count == 0,
            $"{offenders.Count} MCP/web read command(s) inherit Npgsql's 30s default instead of an explicit deadline: "
            + string.Join(", ", offenders));
    }

    /// <summary>
    /// Every command here is built against the STORE, so a store-derived deadline is the right one for it.
    ///
    /// <para>This is the assertion <c>.Storage</c>'s and <c>.Viewer</c>'s pins had no need for, because
    /// those projects only ever talk to the store. <c>.Service</c> talks to monitored servers too, and a
    /// target command stamped with <see cref="McpCommandDeadlines.ReadSeconds"/> would be wrong in a way
    /// nothing else would catch — the value would look deliberate while bounding the wrong hop. So the
    /// receiver is checked rather than assumed, and an unrecognised one fails asking for a decision instead
    /// of getting a default.</para>
    /// </summary>
    [Fact]
    public void EveryCommandInScope_IsBuiltAgainstTheStore_NotAMonitoredTarget()
    {
        var offenders = new List<string>();

        foreach (var path in ReadSurfaceSources())
        {
            var text = RepoFile.ReadRepoFile(path);
            var code = CSharpSourceWalker.StripCommentsAndStrings(text);
            var opensFromStore = code.Contains("postgres.OpenConnectionAsync", StringComparison.Ordinal);

            foreach (Match ctor in s_commandCtor.Matches(code))
            {
                var line = text.Take(ctor.Index).Count(c => c == '\n') + 1;

                /* Match the receiver from the start of the construction's own line, so the token before the
                   dot is in the window whichever way the declaration is written. */
                var lineStart = code.LastIndexOf('\n', ctor.Index) + 1;
                var window = code[lineStart..Math.Min(code.Length, ctor.Index + 200)];

                if (!s_storeReceiver.IsMatch(window))
                {
                    offenders.Add($"{Path.GetFileName(path)}:{line}");
                    continue;
                }

                /* A bare `connection` is only a store connection if this file opened one from the store
                   pool. Without that, the name could be a monitored target's. */
                if (window.Contains("new NpgsqlCommand", StringComparison.Ordinal) && !opensFromStore)
                {
                    offenders.Add($"{Path.GetFileName(path)}:{line} (connection not opened from the store pool)");
                }
            }
        }

        Assert.True(
            offenders.Count == 0,
            $"{offenders.Count} command(s) on this surface have an unrecognised receiver, so it is not established "
            + "whether they address the STORE or a MONITORED TARGET — McpCommandDeadlines holds store bounds, and a "
            + "target command needs its own (the collector runner threads one as a parameter; the HypoPG experiment "
            + "uses a server-side SET LOCAL statement_timeout): "
            + string.Join(", ", offenders));
    }

    /// <summary>
    /// No command on this surface may be created by a delegate handed to someone else, because a deadline
    /// set here is then the only one it can get. Zero today, and this keeps it zero.
    ///
    /// <para><b>The comment stripper is load-bearing on this surface, not defensive.</b> An earlier count
    /// of this project reported one bare method group; it was the PHRASE in running prose inside a
    /// <c>/* */</c> block in <c>Mcp/DarlingMcpStoreMetricsTools.cs</c> — a file inside this very glob, whose
    /// comment reads "the two readers above go through postgres.CreateCommand and leave nothing open". That
    /// particular sentence happens not to match either regex, because what follows the name is a space and a
    /// word rather than a delimiter; the near miss is the point. This repo's comments quote code constantly,
    /// so EVERY scan in this file reads the STRIPPED text — including the construction scan, which the
    /// landed pins run over raw text and where a prose mention of <c>.CreateCommand(</c> would be counted as
    /// an untimed site that no edit could ever fix. That divergence changes no count today (126 either way)
    /// and closes a false-positive direction, which is the one that fails a green build on correct code.
    /// <see cref="TheHandoffScan_ReadsCodeNotProse"/> and the commented-construction case in
    /// <see cref="TheScanner_JudgesTheSiteItself_NotItsNeighbours"/> are the positive controls, so these
    /// negatives cannot pass merely by matching nothing.</para>
    ///
    /// <para><b>The VALUE match reads the stripped text too, and that direction is the graver one.</b> The
    /// scans locate their sites in stripped text but a span handed back from the raw text carries the
    /// comments with it, so a comment inside the two-statement window that spells the deadline satisfies
    /// the value regex and an untimed command reads as correctly TIMED — a false negative in a guard,
    /// where the false positive above merely fails a build. <see cref="StatementSpan"/> is the one seam
    /// every value match here goes through, and
    /// <see cref="AValueSpanCutFromRawText_ReadsACommentedDeadlineAsADeadline"/> reads one source BOTH
    /// ways so the green cannot be vacuous.</para>
    /// </summary>
    [Fact]
    public void NoCommandInScope_IsCreatedByABareMethodGroupHandoff()
    {
        var offenders = new List<string>();

        foreach (var path in ReadSurfaceSources())
        {
            var code = CSharpSourceWalker.StripCommentsAndStrings(RepoFile.ReadRepoFile(path));

            foreach (Match handoff in s_commandFactoryHandoff.Matches(code))
            {
                var line = code.Take(handoff.Index).Count(c => c == '\n') + 1;
                offenders.Add($"{Path.GetFileName(path)}:{line}");
            }
        }

        Assert.True(
            offenders.Count == 0,
            $"{offenders.Count} site(s) hand CreateCommand over as a method group, so the callee builds an untimed "
            + "command this surface cannot reach — pass a factory lambda that sets the deadline: "
            + string.Join(", ", offenders));
    }

    /// <summary>
    /// No COPY writer on this surface, which is the fourth construction shape and the one every landed pin
    /// is blind to. The project's four live importers are the collection sweep's and are swept with it;
    /// asserting their absence HERE is what turns "this scope has none" from an assumption into a fact that
    /// stays true. <see cref="TheImporterScan_MatchesTheRealShape"/> is its positive control.
    /// </summary>
    [Fact]
    public void NoCommandInScope_UsesAnUntimedBinaryCopyImporter()
    {
        var offenders = new List<string>();

        foreach (var path in ReadSurfaceSources())
        {
            var text = RepoFile.ReadRepoFile(path);
            var code = CSharpSourceWalker.StripCommentsAndStrings(text);

            foreach (Match importer in s_binaryImporter.Matches(code))
            {
                var span = StatementSpan(text, importer.Index);

                if (!span.Contains(".Timeout", StringComparison.Ordinal))
                {
                    var line = code.Take(importer.Index).Count(c => c == '\n') + 1;
                    offenders.Add($"{Path.GetFileName(path)}:{line}");
                }
            }
        }

        Assert.True(
            offenders.Count == 0,
            $"{offenders.Count} COPY writer(s) here take NpgsqlBinaryImporter.Timeout from the connection's "
            + "CommandTimeout, so they inherit the same undocumented default and no other pin in this repo can see "
            + "them: " + string.Join(", ", offenders));
    }

    /// <summary>
    /// The read deadline, bounded on both sides — full derivation on
    /// <see cref="McpCommandDeadlines.ReadSeconds"/>.
    ///
    /// <para>Short form. The FLOOR is the managed store's own server-side ceiling: the <c>mcp</c> role's
    /// default <c>statement_timeout</c> is 60 s (15 s before #4442), and it fires on this surface in
    /// production, so a client deadline at or under it would pre-empt a bound that already works and already
    /// names its cause (<c>57014</c>) instead of rendering as a stream fault. That floor dominates the
    /// measured one by more than an order of magnitude — the family's verified reads are sub-second. The
    /// relation to <see cref="StorageCommandDeadlines.McpReadSeconds"/> is now the OPPOSITE of what it used
    /// to be: this composed web/MCP path sits strictly ABOVE the 60 s ceiling, while the <c>.Storage</c>
    /// half deliberately stays under its own #3004 band, so this project's reads must be the LOOSER of the
    /// two, not the tighter.</para>
    /// </summary>
    [Fact]
    public void TheReadDeadline_StaysInsideItsJustifiedBand()
    {
        var seconds = McpCommandDeadlines.ReadSeconds;

        Assert.True(
            seconds > StoreConfigProvider.MinComposeStatementTimeoutSeconds,
            $"read deadline {seconds}s is at or under the {StoreConfigProvider.MinComposeStatementTimeoutSeconds}s "
            + "floor an operator can clamp the role's own statement_timeout to, so it would pre-empt every "
            + "server-side setting rather than backstop them");

        Assert.True(
            seconds > 60,
            $"read deadline {seconds}s is at or under the mcp role's 60s default statement_timeout, so on a managed "
            + "store it would fire FIRST and replace a 57014 that names its cause with Npgsql's "
            + "'Exception while reading from stream', which is the misdiagnosis #2826 exists to prevent");

        Assert.True(
            seconds >= StorageCommandDeadlines.McpReadSeconds,
            $"read deadline {seconds}s is under the {StorageCommandDeadlines.McpReadSeconds}s the .Storage half of "
            + "this SAME surface runs under (the DarlingPg*Reader family, served by the same 136 tools on the same "
            + "pool) — the composed web/MCP path must sit strictly above the server ceiling, which the storage "
            + "readers deliberately do not, so this side can never be the tighter of the two");
    }

    /// <summary>
    /// The composed-query deadline is READ from the store per panel run, not declared — full derivation on
    /// <see cref="McpCommandDeadlines.ResolveComposedQuerySecondsAsync"/>. This fact pins the FALLBACK the
    /// resolver lands on when the store cannot answer.
    ///
    /// <para>Bounded on both sides by the same clamp the role GUC is written through, so the fallback can
    /// never be a value an operator could not have configured, and equal to the shipped default so a store
    /// that cannot answer behaves like a store nobody has tuned. Failing open to something larger would
    /// grant more time precisely when the store is least able to answer for itself, which is the wrong
    /// direction for a deadline whose whole job on a BYO store is to be the only bound there is.</para>
    /// </summary>
    [Fact]
    public void TheComposedQueryFallback_IsAValueAnOperatorCouldHaveConfigured()
    {
        var seconds = McpCommandDeadlines.ComposedQueryFallbackSeconds;

        Assert.InRange(
            seconds,
            StoreConfigProvider.MinComposeStatementTimeoutSeconds,
            StoreConfigProvider.MaxComposeStatementTimeoutSeconds);

        Assert.Equal(seconds, StoreConfigProvider.ClampComposeStatementTimeoutSeconds(seconds));

        /* The shipped default in three other places; a fallback that disagreed with them would make an
           unreadable store behave unlike a never-tuned one for no stated reason. */
        Assert.Equal(new DarlingConfig().ComposeStatementTimeoutSeconds, seconds);

        /* And the clamp's own null/non-positive arm has to land on it, because that is the arm the resolver
           relies on for a missing row or a pre-V78 store rather than branching itself. */
        Assert.Equal(seconds, StoreConfigProvider.ClampComposeStatementTimeoutSeconds(0));
    }

    /// <summary>
    /// The composed-query runner must resolve its deadline PER RUN and must not carry a compile-time one.
    ///
    /// <para><b>This is the staleness guard, and it is structural because the value's correctness is not a
    /// property of any number.</b> <c>compose_statement_timeout_seconds</c> is hot-swappable — #2918 has a
    /// control-plane reload re-assert it onto the roles without a restart — so a deadline captured at host
    /// start, or memoised per data source the way <c>ComposeStoreAvailability.GetRollupsAsync</c> three lines
    /// away deliberately is, compiles and passes every band assertion while being simply wrong after the
    /// first config change. The behavioural half lives in
    /// <c>McpComposedQueryDeadlineLivePostgresTests</c>, which changes the column and requires the resolver
    /// to see it; this half is what fails on a machine with no store.</para>
    /// </summary>
    [Fact]
    public void TheComposedQueryRunner_ResolvesItsDeadlinePerRun()
    {
        var code = CSharpSourceWalker.StripCommentsAndStrings(
            RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "DarlingWebEndpoints.cs"));

        /* #6390 S2c: the run core moved to Storage; it reads the deadline through the host the service builds. */
        var runnerCode = CSharpSourceWalker.StripCommentsAndStrings(
            File.ReadAllText(Path.Combine(
                RepoRoot(), "Darling", "PerformanceMonitor.Darling.Storage", "Compose", "ComposePanelRunner.cs")));
        Assert.Contains("host.ResolveComposedQuerySeconds(postgres", runnerCode, StringComparison.Ordinal);
        Assert.Contains("McpCommandDeadlines.ResolveComposedQuerySecondsAsync", code, StringComparison.Ordinal);

        Assert.DoesNotContain("CommandTimeout = McpCommandDeadlines.ComposedQuery", code, StringComparison.Ordinal);
        Assert.DoesNotContain("MaxComposeStatementTimeoutSeconds", code, StringComparison.Ordinal);

        /* Resolved in the shared runner, so BOTH callers get the same value from the same place. A resolve
           inside RunComposedQueryAsync would be per-QUERY (one store read per annotation source); a resolve
           in the web endpoint only would leave the MCP tool on whatever the other arm passed. */
        /* Anchored on the RETURN TYPE rather than on what follows the open paren: the declaration wraps its
           parameter list, so a line-ending-sensitive anchor here would be CRLF-fragile in exactly the way a
           source-scanning pin must not be — the blobs are LF and the working copies are CRLF. */
        /* #6390 S2c: the shared runner's body is the run core in Storage. */
        var runner = runnerCode.IndexOf("Task<ComposeRunOutcome> RunComposedPanelCoreAsync(", StringComparison.Ordinal);
        Assert.True(runner >= 0, "RunComposedPanelCoreAsync's declaration was not found — the shared runner has moved");

        var resolve = runnerCode.IndexOf("ResolveComposedQuerySeconds(postgres", StringComparison.Ordinal);
        var query = runnerCode.IndexOf("static async Task<JsonArray> RunComposedQueryAsync", StringComparison.Ordinal);
        Assert.True(
            resolve > runner && resolve < query,
            "the resolve does not sit inside the shared RunComposedPanelAsync body — it must happen once per "
            + "run there, not per query inside RunComposedQueryAsync and not in one caller only");
    }

    /// <summary>
    /// A user-authored panel is the one query class on this surface an operator may grant more time than a
    /// fixed-shape read, so the clamp's ceiling has to leave room above the shipped-read deadline. Pinned
    /// against the CLAMP rather than against any resolved value, because the resolved value is whatever the
    /// operator chose and may legitimately be lower.
    /// </summary>
    [Fact]
    public void TheComposedQueryClamp_LeavesRoomAboveTheShippedReadDeadline()
    {
        Assert.True(
            StoreConfigProvider.MaxComposeStatementTimeoutSeconds > McpCommandDeadlines.ReadSeconds,
            $"the compose clamp ceiling {StoreConfigProvider.MaxComposeStatementTimeoutSeconds}s is not above the "
            + $"shipped-read deadline {McpCommandDeadlines.ReadSeconds}s — an operator could then never grant a "
            + "user-authored panel more time than a fixed-shape read, which is the whole reason this regime is "
            + "separate");
    }

    /// <summary>
    /// Scanner blind spots, pinned — a false positive here fails a green build on correct code. The last two
    /// cases are this surface's real shapes: the block form, where the deadline lands INSIDE the
    /// <c>using</c> body because the declaration is not a statement that can be followed, and the
    /// <c>OpenConnectionAsync</c> form.
    ///
    /// <para><b>Two assertions, two different rules, on purpose.</b> The first runs the PRODUCTION
    /// judgement — <see cref="CommandDeadlineScanner"/>, the same call the scan above makes — so these rows
    /// pin what the census actually does rather than a rule that once resembled it. The second deliberately
    /// keeps the bare <see cref="s_setsTimeout"/> over a RAW span, because its claim is about the SPAN and
    /// not about the judgement: every untimed row must read untimed over raw text too, so the one divergence
    /// this pin depends on stays confined to the commented case. Routing that half through the scanner would
    /// make it agree with the first assertion by construction and witness nothing.</para>
    /// </summary>
    [Theory]
    [InlineData(
        "await using var command = postgres.CreateCommand(Sql);\n"
        + "command.CommandTimeout = McpCommandDeadlines.ReadSeconds;\n",
        true)]
    [InlineData(
        "await using var command = postgres.CreateCommand(Sql);\n"
        + "await using var reader = await command.ExecuteReaderAsync(cancellationToken);\n",
        false)]
    [InlineData(
        "using (var untimed = new NpgsqlCommand(\"SELECT 1\", connection))\n"
        + "{\n"
        + "    a = (int)await untimed.ExecuteScalarAsync();\n"
        + "    b = a + 1;\n"
        + "}\n"
        + "using var next = new NpgsqlCommand(OtherSql, connection) { CommandTimeout = 10 };\n",
        false)]
    [InlineData(
        "await using (var command = new NpgsqlCommand(ReportsSql, connection))\n"
        + "{\n"
        + "    command.CommandTimeout = McpCommandDeadlines.ReadSeconds;\n"
        + "    DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);\n"
        + "}\n",
        true)]
    [InlineData(
        "await using var command = postgres.CreateCommand(\n"
        + "    /* the deadline is the statement AFTER the construction for this shape. */\n"
        + "    Sql);\n"
        + "command.CommandTimeout = McpCommandDeadlines.ReadSeconds;\n",
        true)]
    /* A deadline written ONLY in a comment is not a deadline. Spelled WITH the receiver, the way this
       codebase's comments quote code, so the witness cannot pass merely because the value regex wants
       something the prose happens to omit. */
    [InlineData(
        "await using var command = postgres.CreateCommand(Sql);\n"
        + "/* command.CommandTimeout = McpCommandDeadlines.ReadSeconds; */\n"
        + "await using var reader = await command.ExecuteReaderAsync(cancellationToken);\n",
        false)]
    public void TheScanner_JudgesTheSiteItself_NotItsNeighbours(string source, bool expectedTimed)
    {
        var stripped = CSharpSourceWalker.StripCommentsAndStrings(source);
        var ctor = s_commandCtor.Match(stripped);
        Assert.True(ctor.Success, "the fixture did not contain a command construction");

        /* The PRODUCTION judgement, so these rows keep describing what the scan above actually does.
           All six verdicts are unchanged by the move: rows 1, 4 and 5 are certified by the
           name-qualified assignment half, rows 2 and 6 fail both halves, and row 3's borrowable
           neighbour was already out of the two-statement window. */
        Assert.Equal(expectedTimed, CommandDeadlineScanner.SetsAnExplicitDeadline(stripped, ctor.Index));

        /* Every UNTIMED fixture read the way a raw span reads it, so the divergence this pin depends on
           stays confined to the commented case and cannot quietly widen. */
        var rawSpan = CSharpSourceWalker.StatementSpanFrom(source, ctor.Index, statements: 2);

        Assert.True(
            expectedTimed
            || !s_setsTimeout.IsMatch(rawSpan)
            || source.Contains("/*", StringComparison.Ordinal),
            "an untimed fixture read as timed over the raw span for a reason other than a comment — the "
            + "stripped span is narrower than the gap it was written for");
    }

    /// <summary>
    /// The two-sided witness: ONE source, read BOTH ways, with the verdicts pinned in both directions.
    ///
    /// <para><see cref="StatementSpan"/> closes a false NEGATIVE, and a fixture that merely expects the
    /// right answer cannot demonstrate one — it would pass identically if the span were never stripped,
    /// because almost every source reads the same either way. This asserts the DISAGREEMENT itself: the
    /// raw span reads this untimed command as timed, the stripped span reports it. Take the strip away
    /// and this fails on its second assertion instead of going quietly green; take the RAW read away and
    /// it fails on its first, because a witness that no longer witnesses anything is worth as little as
    /// the green it would otherwise report.</para>
    /// </summary>
    [Fact]
    public void AValueSpanCutFromRawText_ReadsACommentedDeadlineAsADeadline()
    {
        const string Source =
            "await using var command = postgres.CreateCommand(AlertHistorySql);\n"
            + "/* command.CommandTimeout = McpCommandDeadlines.ReadSeconds; */\n"
            + "DarlingMcpReadParameters.AddTimestamp(command, sinceUtc);\n";

        var ctor = s_commandCtor.Match(CSharpSourceWalker.StripCommentsAndStrings(Source));
        Assert.True(ctor.Success, "the fixture did not contain a command construction");

        Assert.True(
            s_setsTimeout.IsMatch(CSharpSourceWalker.StatementSpanFrom(Source, ctor.Index, statements: 2)),
            "the raw span no longer reads a commented deadline as a deadline, so this witness no longer "
            + "witnesses anything — the walk or the value regex has moved and the pair must be re-derived");

        Assert.False(
            s_setsTimeout.IsMatch(StatementSpan(Source, ctor.Index)),
            "a deadline written only inside a comment was accepted as this command's deadline, so an "
            + "untimed command on this surface reads as correctly timed");
    }

    /// <summary>
    /// The COPY writer's value check, both ways. Its target is <c>writer.Timeout =</c> in code, so the
    /// commented-deadline gap applies to it identically. This scope has no importer today, which is
    /// precisely why the check has to be right BEFORE one arrives rather than after — the first one added
    /// here would otherwise be waved through by whatever the surrounding prose happens to say.
    /// </summary>
    [Fact]
    public void TheImporterValueCheck_DoesNotAcceptACommentedTimeout()
    {
        const string Source =
            "await using var writer = await connection.BeginBinaryImportAsync(CopySql, cancellationToken);\n"
            + "/* writer.Timeout = McpCommandDeadlines.ReadSeconds; */\n"
            + "await writer.CompleteAsync(cancellationToken);\n";

        var importer = s_binaryImporter.Match(CSharpSourceWalker.StripCommentsAndStrings(Source));
        Assert.True(importer.Success, "the fixture did not contain a COPY writer");

        Assert.True(
            CSharpSourceWalker.StatementSpanFrom(Source, importer.Index, statements: 2)
                .Contains(".Timeout", StringComparison.Ordinal),
            "the raw span no longer reads a commented importer deadline as one, so this witness no longer "
            + "witnesses anything");

        Assert.False(
            StatementSpan(Source, importer.Index).Contains(".Timeout", StringComparison.Ordinal),
            "an importer deadline written only inside a comment was accepted as the writer's deadline");
    }

    /// <summary>
    /// A construction written ONLY inside a comment or a string is not a construction — the positive
    /// control for running the ctor scan over stripped text. The landed pins scan raw text, so each of
    /// these would be a phantom untimed site there, reportable at a line number no edit could fix.
    /// </summary>
    [Theory]
    [InlineData("var command = postgres.CreateCommand(Sql);", true)]
    [InlineData("/* the readers above go through postgres.CreateCommand(Sql) and leave nothing open. */", false)]
    [InlineData("// TODO: replace with new NpgsqlCommand(Sql, connection)", false)]
    [InlineData("var doc = \"await using var c = postgres.CreateCommand(Sql);\";", false)]
    /* The qualified form, which the pre-widening regex read as no construction at all. */
    [InlineData("await using var command = new Npgsql.NpgsqlCommand(Sql, connection);", true)]
    public void TheConstructionScan_ReadsCodeNotProse(string source, bool expectedSite)
    {
        var code = CSharpSourceWalker.StripCommentsAndStrings(source);

        Assert.Equal(expectedSite, s_commandCtor.IsMatch(code));
    }

    /// <summary>
    /// The receiver allowlist's own witnesses, and the reason this test exists: the two monitored-TARGET
    /// shapes that really are in <c>.Service</c> must both be rejected, or the allowlist would let a target
    /// command take a store bound. The store shapes must all be accepted, or the pin fails a green build.
    /// </summary>
    [Theory]
    [InlineData("await using var command = postgres.CreateCommand(Sql);", true)]
    [InlineData("await using var command = _dataSource.CreateCommand(ListSql);", true)]
    [InlineData("using var command = new NpgsqlCommand(LoadEnabledServersSql, connection);", true)]
    /* The collector runner's engine-neutral factory: a monitored target, deadline threaded as a parameter. */
    [InlineData("=> provider.CreateCommand(plan, connection, commandTimeoutSeconds);", false)]
    [InlineData("=> (SqlCommand)SqlServerTargetProvider.Instance.CreateCommand(plan, connection, commandTimeoutSeconds);", false)]
    /* HypotheticalIndexExperiment: a monitored PostgreSQL target, transaction-scoped, bounded by a
       server-side SET LOCAL statement_timeout rather than by any constant here. */
    [InlineData("await using var command = new NpgsqlCommand(sql, connection, (NpgsqlTransaction)transaction);", false)]
    [InlineData("await using var reset = new NpgsqlCommand(\"SELECT hypopg_reset()\", connection);", false)]
    /* A monitored-target command whose connection is not named `connection`: rejected on the receiver,
       whether the type name is qualified or not. DarlingWorker's pg_stat_statements fetch is the real
       qualified one, and it is a target command. */
    [InlineData("await using var command = new NpgsqlCommand(Sql, target, (NpgsqlTransaction)tx);", false)]
    [InlineData("await using var command = new Npgsql.NpgsqlCommand(Sql, target);", false)]
    /* ...and the qualified STORE form is accepted, so widening the ctor regex cannot turn a legitimate
       qualified store construction into an unclassified-receiver false positive. */
    [InlineData("await using var command = new Npgsql.NpgsqlCommand(Sql, connection);", true)]
    /* A receiver whose name merely ENDS in a store receiver's name is NOT one — the false-accept the
       word-boundary closes, and the shape a monitored-target field would plausibly have. */
    [InlineData("await using var command = targetPostgres.CreateCommand(Sql);", false)]
    [InlineData("await using var command = notpostgres.CreateCommand(Sql);", false)]
    [InlineData("await using var command = new NpgsqlCommand(Sql, targetConnection);", false)]
    /* ...while a legitimately qualified store receiver still reads as one: `.` is not a name character. */
    [InlineData("await using var command = this._dataSource.CreateCommand(Sql);", true)]
    [InlineData("await using var command = workMemScope.CreateCommand(Sql);", true)]
    [InlineData("await using var command = parallelScope.CreateCommand(Sql);", true)]
    [InlineData("await using var command = targetWorkMemScope.CreateCommand(Sql);", false)]
    public void TheReceiverAllowlist_AcceptsStoreShapesAndRejectsTargetShapes(string source, bool expectedStore)
    {
        Assert.Equal(expectedStore, s_storeReceiver.IsMatch(source));
    }

    /// <summary>
    /// The method-group scan must read CODE, not prose — the positive control for
    /// <see cref="NoCommandInScope_IsCreatedByABareMethodGroupHandoff"/>, whose assertion is a NEGATIVE and
    /// would otherwise pass by matching nothing at all.
    /// </summary>
    [Theory]
    [InlineData("        Append(connection.CreateCommand, rows);\n", true)]
    [InlineData("        /* not the bare connection.CreateCommand, but a factory. */\n", false)]
    [InlineData("        // pass connection.CreateCommand) here? no.\n", false)]
    [InlineData("        var s = \"connection.CreateCommand,\";\n", false)]
    [InlineData("        var command = connection.CreateCommand();\n", false)]
    public void TheHandoffScan_ReadsCodeNotProse(string source, bool expectedOffender)
    {
        var code = CSharpSourceWalker.StripCommentsAndStrings(source);

        Assert.Equal(expectedOffender, s_commandFactoryHandoff.IsMatch(code));
    }

    /// <summary>
    /// The COPY-writer scan's positive control, matched against the real shipped shape so
    /// <see cref="NoCommandInScope_UsesAnUntimedBinaryCopyImporter"/> cannot pass merely because its regex
    /// matches nothing anywhere.
    /// </summary>
    [Theory]
    [InlineData("await using var writer = await connection.BeginBinaryImportAsync(copySql, cancellationToken);\n", true)]
    [InlineData("/* BeginBinaryImportAsync(sql) inherits the connection's CommandTimeout. */\n", false)]
    [InlineData("await using var writer = await connection.BeginTextImportAsync(copySql);\n", false)]
    public void TheImporterScan_MatchesTheRealShape(string source, bool expectedMatch)
    {
        var code = CSharpSourceWalker.StripCommentsAndStrings(source);

        Assert.Equal(expectedMatch, s_binaryImporter.IsMatch(code));
    }

    /// <summary>
    /// <c>Mcp/</c> recursively, minus build outputs, plus the two named top-level files. See the class
    /// remarks for why the scope is this shape and not the whole project.
    /// </summary>
    private static IEnumerable<string> ReadSurfaceSources()
    {
        var project = Path.Combine(RepoRoot(), "Darling", "PerformanceMonitor.Darling.Service");
        var mcp = Path.Combine(project, "Mcp");

        Assert.True(Directory.Exists(mcp), $"MCP directory not found: {mcp}");

        /* #6390 S2c: the composed-panel run core, whose commands this surface still runs, now lives in Storage's Compose folder. */
        var named = new[] { "DarlingWebEndpoints.cs", Path.Combine("..", "PerformanceMonitor.Darling.Storage", "Compose", "ComposePanelRunner.cs") }
            .Select(f => Path.Combine(project, f))
            .ToArray();

        foreach (var file in named)
        {
            Assert.True(File.Exists(file), $"named read-surface file not found: {file} — it has moved or been renamed");
        }

        /* RECURSIVE over Mcp/, like the .Viewer pin and unlike .Storage's TopDirectoryOnly: the claim is
           "every command this surface creates", and a red-first variant on .Viewer proved a top-level-only
           walk cannot see a planted offender in a subdirectory. bin/ and obj/ are excluded by path SEGMENT,
           because that is where the generated .AssemblyInfo.cs and .g.cs land during a CI build. */
        var paths = Directory.EnumerateFiles(mcp, "*.cs", SearchOption.AllDirectories)
            .Where(p => !IsBuildOutput(project, p))
            .Concat(named)
            .OrderBy(p => p, StringComparer.Ordinal)
            .ToArray();

        Assert.True(paths.Length >= 80, $"the read-surface sweep found only {paths.Length} files — the surface has moved");

        return paths;
    }

    /// <summary>
    /// True when a path sits under a <c>bin</c> or <c>obj</c> tree. Compared as PATH SEGMENTS, so a source
    /// file that merely has "obj" in its name is not excluded.
    /// </summary>
    private static bool IsBuildOutput(string projectDir, string path)
    {
        var relative = Path.GetRelativePath(projectDir, path);
        var segments = relative.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);

        return segments.Any(s =>
            string.Equals(s, "bin", StringComparison.OrdinalIgnoreCase)
            || string.Equals(s, "obj", StringComparison.OrdinalIgnoreCase));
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
