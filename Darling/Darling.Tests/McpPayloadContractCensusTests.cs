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
using System.Text.Json;
using System.Text.RegularExpressions;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// #3653 (from #3541): the parts of the MCP payload contract that hold across every tool on both SKUs.
///
/// <list type="bullet">
/// <item><b>One error shape.</b> Every <c>catch</c> in every tool body returns <c>McpHelpers.FormatError</c>, so no
/// tool hands back an ad-hoc string built from an exception. The envelope, the refusal and the validators are
/// executed here through the product.</item>
/// <item><b>Refuse what you cannot honor.</b> Every bounded parameter reaches a shared validator or a rostered inline
/// refusal, and no parameter is clamped against a ceiling.</item>
/// <item><b>A total is a whole set.</b> Every <c>total_*</c> assigned from a <c>.Count</c> is inventoried with the set
/// it counts.</item>
/// <item><b>Timestamps parse the same on every host.</b> No tool parses one under the host culture.</item>
/// </list>
///
/// <para>Darling's tools are read from source rather than reflected because Lite's must be, and one method for both
/// SKUs is one scope for both. Files whose names carry <c>ForcePlan</c> are outside every sweep here by standing
/// decision.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class McpPayloadContractCensusTests
{
    /* ───────────────────────── the population ───────────────────────── */

    private const string DarlingTools = "Darling/PerformanceMonitor.Darling.Service/Mcp";
    private const string LiteTools = "Lite/Mcp";

    /// <summary>The floor under every both-SKU tool-body sweep: 244 tool methods at the time of writing. A
    /// sweep that examined fewer than this has a marker that stopped matching, and would pass for free.</summary>
    private const int ToolBodyFloor = 150;

    /// <summary>
    /// Every tool method on both SKUs: its file, its name, and its span from the <c>[McpServerTool]</c>
    /// attribute to the member's closing brace. The span ends at the METHOD, not at the next attribute, so a
    /// private helper below the last tool in a file (a wire-shape builder, a parse helper) is not read as
    /// part of a tool — the page census slices to the next attribute, which is right for a payload-key
    /// survey and wrong for a catch survey, where a helper's own catch would be charged to the tool above it.
    /// </summary>
    private static IEnumerable<(string File, string Tool, string Span, string Source)> ToolMethods()
    {
        foreach (var (file, source) in ToolSources())
        {
            var marks = Regex.Matches(source, @"\[McpServerTool\(Name = ""([a-z_0-9]+)""");
            for (var i = 0; i < marks.Count; i++)
            {
                var close = source.IndexOf("\n    }\n", marks[i].Index, StringComparison.Ordinal);
                var end = close < 0 ? source.Length : close + 6;
                yield return (file, marks[i].Groups[1].Value, source[marks[i].Index..end], source);
            }
        }
    }

    private static IEnumerable<(string File, string Source)> ToolSources()
    {
        foreach (var directory in new[] { DarlingTools, LiteTools })
        {
            var root = RepoFile.PathTo(directory);
            foreach (var file in Directory.EnumerateFiles(root, "*.cs").Order(StringComparer.Ordinal))
            {
                var name = Path.GetFileName(file);
                if (name.Contains("ForcePlan", StringComparison.Ordinal))
                {
                    continue;
                }

                /* A split type is one source under its <Type>.cs name: RepoFile joins the partials to it. */
                var type = name[..name.IndexOf('.', StringComparison.Ordinal)];
                if (name != type + ".cs" && RepoFile.IsSplitType(type))
                {
                    continue;
                }

                yield return (name, RepoFile.ReadRepoFile(file).Replace("\r\n", "\n", StringComparison.Ordinal));
            }
        }
    }

    /* ───────────────────────── rule: errors one shape ───────────────────────── */

    /// <summary>
    /// The catches in a tool method whose return is not the one helper. Empty: the one there was
    /// (<c>list_servers</c> returned an interpolated sentence of its own) went through <c>McpHelpers.FormatError</c>
    /// in #3653's vocabulary lane, and the 30 PostgreSQL-side catches that called <c>McpHelpers.Status("error", …)</c>
    /// directly — the retired second dialect — went through it under #3653 Q11. Kept as a roster rather than a
    /// bare "zero" so a new ad-hoc return fails by name and a deliberate exception has somewhere to state its
    /// reason. One exception since #5916: <c>set_alert_threshold_override</c> answers two store faults an operator can act on
    /// with a status word rather than an error (<c>precondition</c> when the store role lacks the table grant, and a refusal
    /// naming a server removed from the configuration), because a client that reads <c>status</c> must see "do this" and not
    /// a failed call. The same holds for <c>merge_deadlock_signatures</c> (#6006): <c>precondition</c> when the mcp role lacks the merge-table grant.
    /// The four investigation admin tools (#6400) do likewise: <c>precondition</c> when a bring-your-own store's mcp role was never re-provisioned with their column grants.
    /// </summary>
    public static readonly (string File, string Tool)[] AdHocErrorReturns =
    [
        ("DarlingMcpThresholdOverrideTools.cs", "set_alert_threshold_override"),
        ("DarlingMcpSignatureMergeTools.cs", "merge_deadlock_signatures"),
        ("DarlingMcpInvestigationAdminTools.cs", "write_investigation_note"),
        ("DarlingMcpInvestigationAdminTools.cs", "approve_investigation_note"),
        ("DarlingMcpInvestigationAdminTools.cs", "reject_investigation_note"),
        ("DarlingMcpInvestigationAdminTools.cs", "close_investigation_request"),
        ("DarlingMcpInvestigationFeedbackTools.cs", "start_practice_request"),
        ("DarlingMcpInvestigationFeedbackTools.cs", "save_environment_profile"),
        ("DarlingMcpInvestigationFeedbackTools.cs", "record_investigation_feedback"),
    ];

    /// <summary>
    /// The floor under the one-helper count. 243 catch returns route through <c>FormatError</c> at the time of
    /// writing (the remaining seven are the write tools' <c>Outcome("invalid", …)</c> and the gates); a sweep
    /// that found fewer has a helper marker that stopped matching — a renamed helper would otherwise pass as
    /// "no ad-hoc returns" for free.
    /// </summary>
    private const int EnvelopeReturnFloor = 200;

    /// <summary>
    /// Every <c>return</c> inside a <c>catch</c> in a tool method, on both SKUs, is one of: the ONE error
    /// helper (<c>McpHelpers.FormatError</c>, directly or through <c>Task.FromResult</c> on the synchronous
    /// tools — the <c>{"status":"error", message, hints}</c> envelope since #3653 Q11), the write tools'
    /// <c>Outcome("invalid", …)</c> for a body that would not parse (#3615's write contract), or a gate
    /// computed above the catch (<c>gated</c> / <c>capability</c> / <c>precondition</c> — a <c>Status</c>
    /// envelope already built). Anything else is an ad-hoc error and must be in <see cref="AdHocErrorReturns"/>
    /// exactly — INCLUDING a direct <c>McpHelpers.Status("error", …)</c>, which reaches the same wire shape by
    /// a second path and is exactly how the "Reading X failed" grammar drifted away from "Error during X" the
    /// first time. One helper owns the shape and the grammar; the census holds the helper, not the shape.
    ///
    /// <para>Bound: catch blocks are located on the comments-and-strings-stripped text (a description that
    /// says "catch-all rows" is prose, not a keyword), brace-balanced there, and the return expressions read
    /// off the same span of the real source with comments removed. 250 catch returns at the time of writing;
    /// the floor is 200, and the helper-routed count has its own floor (<see cref="EnvelopeReturnFloor"/>) so
    /// the classifier's first arm cannot silently stop matching while the ad-hoc roster stays empty.</para>
    /// </summary>
    [Fact]
    public void EveryToolCatch_ReturnsThroughASharedErrorShape_AndNoNewAdHocReturnAppears()
    {
        var returns = 0;
        var envelopes = 0;
        var adHoc = new List<(string File, string Tool)>();
        var offenders = new List<string>();

        foreach (var (file, tool, span, _) in ToolMethods())
        {
            foreach (var expression in CatchReturns(span))
            {
                returns++;
                var shape = ClassifyErrorReturn(expression);
                if (shape == ErrorShape.Envelope)
                {
                    envelopes++;
                }

                if (shape == ErrorShape.AdHoc)
                {
                    adHoc.Add((file, tool));
                    offenders.Add($"{file} {tool}: return {expression}");
                }
            }
        }

        Assert.True(returns >= 200, $"only {returns} catch returns were examined across both SKUs; the catch marker has stopped matching");
        Assert.True(envelopes >= EnvelopeReturnFloor, $"only {envelopes} catch returns route through McpHelpers.FormatError; the helper marker has stopped matching");

        /* One direction only (#5950): a NEW ad-hoc catch return outside the roster fails by name. A roster entry
           whose catch has since been routed through FormatError is harmless and needs no edit. */
        var newAdHoc = offenders.Where(o => !AdHocErrorReturns.Any(r => o.StartsWith($"{r.File} {r.Tool}:", StringComparison.Ordinal))).ToList();
        Assert.True(
            newAdHoc.Count == 0,
            "a catch returns something that is not McpHelpers.FormatError and is not in the ad-hoc roster (a direct Status(\"error\") is the retired dialect): ["
            + string.Join("; ", newAdHoc)
            + "]");
    }

    /// <summary>
    /// The one error shape, EXECUTED rather than read off a doc comment: <c>FormatError</c>'s output parses as
    /// JSON, its <c>status</c> is <c>error</c>, its <c>message</c> is the unchanged sentence (so a log grep for
    /// "Error during" still finds every failure), its <c>hints.operation</c> is the tool name verbatim, and it is
    /// byte-for-byte what <c>Status("error", sentence, new { operation })</c> builds — the same serializer, the
    /// same key order — so there is one envelope, not a look-alike. Before #3653 Q11 this fact asserted the
    /// opposite (that the sentence would NOT parse), which is the wire change in one line.
    /// </summary>
    [Fact]
    public void TheOneErrorShape_IsTheEnvelope_ExecutedThroughFormatError()
    {
        var wire = McpHelpers.FormatError("reading x", new InvalidOperationException("boom"));

        using var envelope = JsonDocument.Parse(wire);
        Assert.Equal("error", envelope.RootElement.GetProperty("status").GetString());
        Assert.Equal("Error during reading x: boom", envelope.RootElement.GetProperty("message").GetString());
        Assert.Equal("reading x", envelope.RootElement.GetProperty("hints").GetProperty("operation").GetString());
        Assert.Equal(3, envelope.RootElement.EnumerateObject().Count());

        Assert.Equal(McpHelpers.Status("error", "Error during reading x: boom", new { operation = "reading x" }), wire);
        Assert.Equal("Error during reading x: boom", McpHelpers.ErrorSentence("reading x", new InvalidOperationException("boom")));
    }

    /// <summary>
    /// The recognizer the consumers branch on (the web surface's HTTP mapping, the test guards that used to
    /// read <c>StartsWith("Error during")</c>), executed against the producer: it fires on <c>FormatError</c>'s
    /// output (and on a hand-built <c>Status("error", …)</c>, which is exactly why the tree may no longer
    /// build one outside <c>FormatError</c>),
    /// tolerates leading whitespace the way the web sniff does, and does NOT fire on a miss envelope, on the
    /// refusal envelope, on a data payload whose first key begins with <c>status</c>, or on the retired bare
    /// sentence. <c>ErrorMessageOf</c> unwraps the sentence from either status-word envelope and hands anything
    /// else back untouched.
    /// </summary>
    [Fact]
    public void TheErrorEnvelopeRecognizer_FiresOnTheProducer_AndNotOnItsNeighbours()
    {
        var wire = McpHelpers.FormatError("get_x", new InvalidOperationException("boom"));
        Assert.StartsWith(McpHelpers.ErrorEnvelopePrefix, wire, StringComparison.Ordinal);
        Assert.True(McpHelpers.IsErrorEnvelope(wire));
        Assert.True(McpHelpers.IsErrorEnvelope(McpHelpers.Status("error", "Invalid limit value '0'.")));
        Assert.True(McpHelpers.IsErrorEnvelope("  " + wire));

        Assert.False(McpHelpers.IsErrorEnvelope(McpHelpers.Status("empty", "nothing")));
        Assert.False(McpHelpers.IsErrorEnvelope(McpHelpers.Status("precondition", "Query Store is off", new { statement = "ALTER DATABASE" })));
        Assert.False(McpHelpers.IsErrorEnvelope(McpHelpers.Refusal("limit", "Invalid limit value '0'.")));
        Assert.False(McpHelpers.IsErrorEnvelope("{\"status_counts\":{\"error\":2}}"));
        Assert.False(McpHelpers.IsErrorEnvelope("{\"status\":\"error_count\",\"message\":\"x\"}"));
        Assert.False(McpHelpers.IsErrorEnvelope("Error during get_x: boom"));
        Assert.False(McpHelpers.IsErrorEnvelope(null));
        Assert.False(McpHelpers.IsErrorEnvelope(""));

        Assert.Equal("Error during get_x: boom", McpHelpers.ErrorMessageOf(wire));
        Assert.Equal("Invalid limit value '0'.", McpHelpers.ErrorMessageOf(McpHelpers.Status("error", "Invalid limit value '0'.")));
        Assert.Equal("Invalid limit value '0'.", McpHelpers.ErrorMessageOf(McpHelpers.Refusal("limit", "Invalid limit value '0'.")));
        Assert.Equal("Could not resolve server.", McpHelpers.ErrorMessageOf("Could not resolve server."));
        Assert.Equal("{\"status\":\"error\",oops", McpHelpers.ErrorMessageOf("{\"status\":\"error\",oops"));
        Assert.Equal("{\"status\":\"invalid\",oops", McpHelpers.ErrorMessageOf("{\"status\":\"invalid\",oops"));
    }

    /// <summary>The classifier, witnessed against each shape as it appears in the tree — and against the one
    /// that no longer does: a direct <c>Status("error", …)</c> in a catch is the retired PostgreSQL dialect and
    /// is AD-HOC now, so its return fails as THE regression rather than as a roster surprise.</summary>
    [Theory]
    [InlineData("McpHelpers.FormatError(\"get_x\", ex)", ErrorShape.Envelope)]
    [InlineData("McpHelpers.FormatError(\"get_pg_deadlocks\", ex)", ErrorShape.Envelope)]
    [InlineData("Task.FromResult(McpHelpers.FormatError(\"validate_custom_view\", ex))", ErrorShape.Envelope)]
    [InlineData("McpHelpers.Status(\"error\", $\"Reading PostgreSQL deadlocks failed: {ex.Message}\")", ErrorShape.AdHoc)]
    [InlineData("Outcome(\"invalid\", $\"settings_json is not valid JSON: {ex.Message}\")", ErrorShape.WriteOutcome)]
    [InlineData("gated", ErrorShape.Gate)]
    [InlineData("$\"Could not read the servers registry from the Postgres store: {ex.Message}\"", ErrorShape.AdHoc)]
    [InlineData("$\"Error during get_x: {ex.Message}\"", ErrorShape.AdHoc)]
    [InlineData("JsonSerializer.Serialize(new { error = ex.Message })", ErrorShape.AdHoc)]
    [InlineData("McpHelpers.Status(\"empty\", \"nothing\")", ErrorShape.AdHoc)]
    public void TheErrorShapeClassifier_NamesEachShape(string expression, ErrorShape expected) =>
        Assert.Equal(expected, ClassifyErrorReturn(expression));

    public enum ErrorShape { Envelope, WriteOutcome, Gate, AdHoc }

    private static ErrorShape ClassifyErrorReturn(string expression)
    {
        if (expression.StartsWith("McpHelpers.FormatError(", StringComparison.Ordinal)
            || expression.StartsWith("Task.FromResult(McpHelpers.FormatError(", StringComparison.Ordinal))
        {
            return ErrorShape.Envelope;
        }

        if (expression.StartsWith("Outcome(\"invalid\"", StringComparison.Ordinal))
        {
            return ErrorShape.WriteOutcome;
        }

        if (expression is "gated" or "capability" or "precondition")
        {
            return ErrorShape.Gate;
        }

        return ErrorShape.AdHoc;
    }

    /// <summary>Each <c>return …;</c> expression inside each <c>catch</c> block of <paramref name="span"/>,
    /// whitespace collapsed. Structure is read off the stripped text so a literal cannot open a block.</summary>
    private static IEnumerable<string> CatchReturns(string span)
    {
        var code = CSharpSourceWalker.StripCommentsAndStrings(span);
        foreach (Match keyword in Regex.Matches(code, @"\bcatch\b\s*(\([^)]*\))?\s*(when\s*\([^)]*\))?\s*\{"))
        {
            var open = keyword.Index + keyword.Length - 1;
            var block = CSharpSourceWalker.BraceBalanced(code, open);
            var body = StripComments(span.Substring(open, block.Length));
            foreach (Match ret in Regex.Matches(body, @"\breturn\s+(.+?);", RegexOptions.Singleline))
            {
                yield return Regex.Replace(ret.Groups[1].Value, @"\s+", " ").Trim();
            }
        }
    }

    /* ───────────────────────── rule: refusals one shape (#3739) ───────────────────────── */

    /// <summary>
    /// The one refusal shape, EXECUTED rather than read off a doc comment: <c>Refusal</c>'s output parses, its
    /// <c>status</c> is <c>invalid</c>, its <c>message</c> is the sentence untouched, its <c>hints.parameter</c> is
    /// the parameter verbatim, and it is byte-for-byte what <c>Status("invalid", sentence, new { parameter })</c>
    /// builds. Then every shared validator, driven past its bound, hands back exactly that envelope for exactly
    /// its parameter — so the four hundred pass-through sites the census above walks are carrying the shape
    /// this fact proves, not a look-alike. The recognizer fires on the producer and on the write tools'
    /// <c>Outcome("invalid", …)</c> bytes, and not on its neighbours.
    /// </summary>
    [Fact]
    public void TheOneRefusalShape_IsTheEnvelope_ExecutedThroughRefusal_AndEveryValidatorBuildsIt()
    {
        var wire = McpHelpers.Refusal("hours_back", "Invalid hours_back value '0'.");

        using var envelope = JsonDocument.Parse(wire);
        Assert.Equal("invalid", envelope.RootElement.GetProperty("status").GetString());
        Assert.Equal("Invalid hours_back value '0'.", envelope.RootElement.GetProperty("message").GetString());
        Assert.Equal("hours_back", envelope.RootElement.GetProperty("hints").GetProperty("parameter").GetString());
        Assert.Equal(3, envelope.RootElement.EnumerateObject().Count());
        Assert.Equal(McpHelpers.Status("invalid", "Invalid hours_back value '0'.", new { parameter = "hours_back" }), wire);

        Assert.StartsWith(McpHelpers.InvalidEnvelopePrefix, wire, StringComparison.Ordinal);
        Assert.True(McpHelpers.IsRefusalEnvelope(wire));
        Assert.True(McpHelpers.IsRefusalEnvelope("  " + wire));
        Assert.True(McpHelpers.IsRefusalEnvelope(JsonSerializer.Serialize(new { status = "invalid", message = "rule_id is required." }, McpHelpers.JsonOptions)));
        Assert.False(McpHelpers.IsRefusalEnvelope(McpHelpers.FormatError("get_x", new InvalidOperationException("boom"))));
        Assert.False(McpHelpers.IsRefusalEnvelope(McpHelpers.Status("empty", "nothing")));
        Assert.False(McpHelpers.IsRefusalEnvelope("{\"status\":\"invalid_count\",\"message\":\"x\"}"));
        Assert.False(McpHelpers.IsRefusalEnvelope("Invalid hours_back value '0'."));
        Assert.False(McpHelpers.IsRefusalEnvelope(null));
        Assert.False(McpHelpers.IsRefusalEnvelope(""));

        /* Every validator, past its bound, IS Refusal(its parameter, its sentence). */
        AssertRefusal(McpHelpers.ValidateHoursBack(0), "hours_back");
        AssertRefusal(McpHelpers.ValidateHoursBack(169), "hours_back");
        AssertRefusal(McpHelpers.ValidateDaysBack(0, 60), "days_back");
        AssertRefusal(McpHelpers.ValidateTop(0), "limit");
        AssertRefusal(McpHelpers.ValidateTop(1001, "top"), "top");
        AssertRefusal(McpHelpers.ValidateQueryId(0), "query_id");
        AssertRefusal(McpHelpers.ValidateWindow(0, null, out _), "hours_back");
        AssertRefusal(McpHelpers.ValidateWindow(4, "last tuesday", out _), "as_of");
        AssertRefusal(McpHelpers.ValidateUncappedWindow(-24, null, out _), "hours_back");
        AssertRefusal(McpHelpers.ResolveAsOf("2099-01-01T00:00:00Z", out _), "as_of");
        AssertRefusal(McpHelpers.ParseSummaryDate("01/02/2026", out _), "summary_date");
        AssertRefusal(McpHelpers.ValidateChoice("perfmon", new[] { "dmv", "xe" }, "source"), "source");
        AssertRefusal(McpHelpers.ValidateMinMs(-1, "min_duration_ms"), "min_duration_ms");

        /* And the producers outside McpHelpers that the census accepts as shared: the watch-state validator, the
           trend-width resolvers (#3897) — out of range, over the read's cap (naming the width that fits), and a
           width the hourly rollup cannot serve — and the resolver. */
        AssertRefusal(DarlingFleetSweepEndpoints.ValidateWatchState("garbage", "watch_state"), "watch_state");
        AssertRefusal(TrendBuckets.Resolve(24, 0, 1, TrendBudget.Mcp(TrendBuckets.DurationMaxPoints), out _), "bucket_minutes");
        AssertRefusal(TrendBuckets.ValidateWidth(1441), "bucket_minutes");
        AssertRefusal(TrendBuckets.Resolve(24, 1, 6, TrendBudget.Mcp(TrendBuckets.FileIoMaxPoints), out _), "bucket_minutes");
        AssertRefusal(TrendBuckets.RequireWholeHours(30, 4), "bucket_minutes");
        var (_, miss) = DarlingServerResolver.ResolveOrError(new[] { new RegisteredServer(1, "box-a", null) }, "box-b", DarlingPeerDirectory.Snapshot.Empty);
        AssertRefusal(miss, "server_name");
    }

    private static void AssertRefusal(string? wire, string parameter)
    {
        Assert.NotNull(wire);
        Assert.True(McpHelpers.IsRefusalEnvelope(wire));
        /* The envelope is what Refusal builds for exactly this parameter around whatever sentence the validator
           worded. The sentence itself is not pinned (#9390): each reword of a served sentence only ever edited the
           literal here, and the tool tests pin the fragments a caller depends on. */
        var message = McpHelpers.ErrorMessageOf(wire!);
        Assert.False(string.IsNullOrWhiteSpace(message));
        Assert.Equal(McpHelpers.Refusal(parameter, message!), wire);
    }

    /* ───────────────────────── rule: refuse what you cannot honor ───────────────────────── */

    /// <summary>The parameters whose values a tool can fail to honor: a span, a cap, an anchor.</summary>
    private static readonly string[] BoundedParameters = ["hours_back", "limit", "top", "days_back", "as_of"];

    /// <summary>
    /// The tools that refuse a bad <c>days_back</c> INLINE (<c>if (days_back &lt;= 0 || days_back &gt; Max…)
    /// return "Invalid days_back …"</c>) rather than through a <c>McpHelpers</c> validator. Empty since #3653's
    /// vocabulary lane added <c>McpHelpers.ValidateDaysBack(daysBack, maxDaysBack)</c> and moved the five sites
    /// onto it — each keeping its own ceiling (60 / 90 / 366 / 400 days: the retention of the series it reads).
    /// Kept as a roster so a new inline refusal fails by name.
    /// </summary>
    public static readonly (string File, string Tool)[] InlineDaysBackRefusals = [];

    /// <summary>The tools whose only bounded parameter is a <c>limit</c> they refuse inline with the shared sentence
    /// (<c>if (limit &lt; 1 || limit &gt; Max…)</c>), because the tool has no window to validate beside it.</summary>
    public static readonly (string File, string Tool)[] InlineLimitRefusals =
    [
        ("DarlingMcpFinOpsInventoryTools.cs", "get_finops_inventory"),
        ("DarlingMcpInvestigationTools.cs", "list_investigation_requests"),
        ("McpInvestigationTools.cs", "list_investigation_requests"),
    ];

    private static readonly Regex InlineLimitRefusal = new(
        @"if \(limit < 1 \|\| limit > [\w.]+\)", RegexOptions.Compiled);

    private static readonly Regex SharedValidatorCall = new(
        @"\bMcpHelpers\.(ValidateWindow|ValidateUncappedWindow|ValidateHoursBack|ValidateDaysBack|ValidateTop|ResolveAsOf|ParseSummaryDate)\("
        + @"|\bDarlingReadWindow\.(Validate|ValidateUncapped|ValidateHoursBack|ValidateDaysBack)\(", // #5814: the shared checks plus the window note
        RegexOptions.Compiled);

    private static readonly Regex InlineDaysBackRefusal = new(
        @"if \(days_back <= 0 \|\| days_back > [\w.]+\)", RegexOptions.Compiled);

    /// <summary>
    /// Every tool method that declares a bounded parameter validates it through the shared validators —
    /// in its own span, or in a same-file private helper the span calls (the nine health-parser tools share
    /// one <c>CollectAsync</c>) — or is a rostered inline <c>days_back</c> refusal, exactly (none today).
    ///
    /// <para>Bound: parameters are read off the method signature (the text before the first member-indent
    /// brace), matched by declared name; a helper counts when the span names it and its own body carries a
    /// validator call. 156 tool methods declare a bounded parameter at the time of writing; the floor is 100.</para>
    /// </summary>
    [Fact]
    public void EveryBoundedParameter_ReachesASharedValidator_OrARosteredInlineRefusal()
    {
        var examined = 0;
        var unvalidated = new List<string>();
        var inlineSeen = new List<(string File, string Tool)>();

        foreach (var (file, tool, span, source) in ToolMethods())
        {
            var code = CSharpSourceWalker.StripCommentsAndStrings(span);
            var brace = code.IndexOf("\n    {", StringComparison.Ordinal);
            var signature = brace < 0 ? code : code[..brace];
            var declared = BoundedParameters
                .Where(p => Regex.IsMatch(signature, @"\b(int|string\?|int\?)\s+" + p + @"\b"))
                .ToList();
            if (declared.Count == 0)
            {
                continue;
            }

            examined++;
            /* Recorded BEFORE the validator test, because get_daily_summary_range refuses days_back inline AND
               resolves as_of through the shared parser — an early continue would hide the inline site. */
            var inline = InlineDaysBackRefusal.IsMatch(code);
            if (inline)
            {
                inlineSeen.Add((file, tool));
            }

            if (declared.SequenceEqual(["limit"]) && InlineLimitRefusal.IsMatch(code)
                && InlineLimitRefusals.Contains((file, tool)))
            {
                continue;
            }

            if (inline || SharedValidatorCall.IsMatch(code) || CallsAValidatingHelper(code, source))
            {
                continue;
            }

            unvalidated.Add($"{file} {tool} ({string.Join(", ", declared)})");
        }

        Assert.True(examined >= 100, $"only {examined} tool methods declare a bounded parameter; the signature marker has stopped matching");
        Assert.True(unvalidated.Count == 0,
            "these tools take a bounded parameter and neither validate it through McpHelpers nor refuse it inline — a value they cannot honor must be refused, never clamped or ignored: "
            + string.Join("; ", unvalidated));
        var newInline = inlineSeen.Where(s => !InlineDaysBackRefusals.Contains(s)).ToList();
        Assert.True(newInline.Count == 0,
            "a tool refuses days_back inline instead of through the shared validator and is not in the roster: [" + string.Join(", ", newInline.Select(t => $"{t.File} {t.Tool}")) + "]");
    }

    /// <summary>The day-grained validator, executed at its boundaries: it refuses zero, negatives and one past
    /// the ceiling it is handed, accepts the ceiling itself, and speaks the first sentence of
    /// <c>ValidateHoursBack</c>'s refusal — the sentence the two range-tool tests
    /// (<c>DarlingDailySummaryRangeTests</c>, Lite's <c>DailySummaryRangeToolTests</c>) pin on the wire.</summary>
    [Fact]
    public void ValidateDaysBack_RefusesOutsideTheCeilingItIsHanded_InTheSharedSentence()
    {
        Assert.Null(McpHelpers.ValidateDaysBack(1, 60));
        Assert.Null(McpHelpers.ValidateDaysBack(60, 60));
        /* The sentence rides the `invalid` envelope since #3739; the pin is about the words, read back out. */
        Assert.Equal("Invalid days_back value '0'. Must be a positive integer (1-60).", McpHelpers.ErrorMessageOf(McpHelpers.ValidateDaysBack(0, 60)!));
        Assert.Equal("Invalid days_back value '-7'. Must be a positive integer (1-60).", McpHelpers.ErrorMessageOf(McpHelpers.ValidateDaysBack(-7, 60)!));
        Assert.Equal("Invalid days_back value '61'. Must be a positive integer (1-60).", McpHelpers.ErrorMessageOf(McpHelpers.ValidateDaysBack(61, 60)!));
        Assert.Equal("Invalid days_back value '367'. Must be a positive integer (1-366).", McpHelpers.ErrorMessageOf(McpHelpers.ValidateDaysBack(367, McpHelpers.MaxDailySummaryDaysBack)!));
        /* The sentence shape is ValidateHoursBack's first sentence, word for word but for the parameter. */
        Assert.StartsWith("Invalid hours_back value '0'. Must be a positive integer (1-", McpHelpers.ErrorMessageOf(McpHelpers.ValidateHoursBack(0)!), StringComparison.Ordinal);
    }

    /// <summary>A same-file <c>private static</c> member the span calls whose own body carries a validator call.</summary>
    private static bool CallsAValidatingHelper(string toolCode, string source)
    {
        var fileCode = CSharpSourceWalker.StripCommentsAndStrings(source);
        foreach (Match helper in Regex.Matches(fileCode, @"\n    private static [\w<>\[\]?,. ]+\s+(\w+)(?:<\w+>)?\("))
        {
            var name = helper.Groups[1].Value;
            if (!Regex.IsMatch(toolCode, @"\b" + Regex.Escape(name) + @"\s*(<[^>]+>)?\("))
            {
                continue;
            }

            var close = fileCode.IndexOf("\n    }\n", helper.Index + 1, StringComparison.Ordinal);
            var body = close < 0 ? fileCode[helper.Index..] : fileCode[helper.Index..close];
            if (SharedValidatorCall.IsMatch(body))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// A parameter clamped against a ceiling or a literal — <c>Math.Clamp(limit, 1, MaxTop)</c>,
    /// <c>Math.Min(hours_back, 168)</c>, <c>limit = Math.Max(1, limit)</c> — which answers a request the
    /// tool cannot honor with a quietly different one. NOT <c>Math.Min(rows.Count, limit)</c>: that is the
    /// page's count, a fact about what came back, and it is matched as such in the witness below.
    /// </summary>
    private static readonly Regex ClampOfParameter = new(
        @"\b(?:limit|top|hours_back|days_back|minutes_back)\s*=\s*Math\.(?:Clamp|Min|Max)\("
        + @"|\bMath\.(?:Clamp|Min|Max)\(\s*(?:limit|top|hours_back|days_back|minutes_back)\s*,\s*(?:\d+|[\w.]*Max\w*)\b"
        + @"|\bMath\.(?:Clamp|Min|Max)\(\s*(?:\d+|[\w.]*Max\w*)\s*,\s*(?:limit|top|hours_back|days_back|minutes_back)\b",
        RegexOptions.Compiled);

    /// <summary>
    /// No tool on either SKU clamps a bounded parameter. Zero hits at the time of writing, so this fact is a
    /// negative census and carries its own controls: the population floor, and the witness below that proves
    /// the matcher fires on the defect shapes and not on the page-count idiom that shares its tokens.
    /// </summary>
    [Fact]
    public void NoTool_ClampsABoundedParameter_OnEitherSku()
    {
        var examined = 0;
        var offenders = new List<string>();
        foreach (var (file, tool, span, _) in ToolMethods())
        {
            examined++;
            var hit = ClampOfParameter.Match(CSharpSourceWalker.StripCommentsAndStrings(span));
            if (hit.Success)
            {
                offenders.Add($"{file} {tool}: {hit.Value}");
            }
        }

        Assert.True(examined >= ToolBodyFloor, $"only {examined} tool methods were examined across both SKUs; the marker has stopped matching");
        Assert.True(offenders.Count == 0, "these tools clamp a parameter instead of refusing it: " + string.Join("; ", offenders));
    }

    [Fact]
    public void TheClampDiscriminator_FlagsTheDefectShapes_AndPassesThePageCount()
    {
        Assert.Matches(ClampOfParameter, "            limit = Math.Clamp(limit, 1, McpHelpers.MaxTop);");
        Assert.Matches(ClampOfParameter, "            var hours = Math.Min(hours_back, 168);");
        Assert.Matches(ClampOfParameter, "            var effective = Math.Min(McpHelpers.MaxTop, top);");
        Assert.Matches(ClampOfParameter, "            top = Math.Max(1, top);");
        /* The page's count is a measurement of the page, not a rewrite of the request. */
        Assert.DoesNotMatch(ClampOfParameter, "                shown = Math.Min(rows.Count, limit),");
        Assert.DoesNotMatch(ClampOfParameter, "                withheld = Math.Max(0, databasesTotal - perDatabase.Count),");
        Assert.DoesNotMatch(ClampOfParameter, "                    bucket_label = labels[Math.Clamp(c.BucketIndex, 0, HeatmapBucketCount - 1)],");
    }

    /* ───────────────────────── rule: name = truth — the two greps ───────────────────────── */

    /// <summary>
    /// Every <c>total_*</c> key assigned from a <c>.Count</c> or <c>.Length</c> in a tool body on either SKU,
    /// with the set it counts. Each one is a WHOLE set — an uncapped read, or the collected fact list — so
    /// the name is true; a page count under this prefix is the #3594 defect and belongs in
    /// <see cref="McpPageContractTests.NoPagedTool_PublishesAPageCountAsATotal_OnEitherSku"/>'s population,
    /// not here. The roster is exact so a new <c>total_* = x.Count</c> has to prove its set is whole by
    /// joining it with a reason, and so a renamed one (<c>*_returned</c>) shrinks it.
    /// </summary>
    public static readonly (string File, string Tool, string Assignment, string Set)[] TotalsAssignedFromAWholeSetCount =
    [
        ("DarlingMcpAlertTools.cs", "get_mute_rules", "total_count = list.Count", "every mute rule; the read has no cap"),
        ("DarlingMcpDefaultTraceTools.cs", "get_default_trace_events", "total_events = significant.Count", "every significant event in the window; the read has no cap and the page is Take(limit) beside it as shown"),
        ("DarlingMcpHealthParserTools.cs", "get_health_parser_system_health", "total_entries = c.Rows.Count", "every shredded entry in the window; shredded in C# from every XML in the window, the page is Take(limit) beside it as shown"),
        ("DarlingMcpTools.cs", "get_analysis_facts", "total_facts = facts.Count", "every collected fact; shown is the filtered count beside it"),
        ("DarlingMcpTools.cs", "get_analysis_findings", "total_occurrences = findings.Count", "every retained occurrence of the finding; shown beside it"),
        ("McpAlertTools.cs", "get_mute_rules", "total_count = rules.Count", "every mute rule; the read has no cap"),
        ("McpAnalysisTools.cs", "get_analysis_facts", "total_facts = facts.Count", "every collected fact; shown is the filtered count beside it"),
        ("McpAnalysisTools.cs", "get_analysis_findings", "total_occurrences = findings.Count", "every retained occurrence of the finding; shown beside it"),
        ("McpDefaultTraceTools.cs", "get_default_trace_events", "total_events = rows.Count", "every significant event in the window; the read has no cap and the page is Take(limit) beside it as shown"),
        ("McpHealthParserTools.cs", "get_health_parser_system_health", "total_entries = rows.Count", "every shredded entry in the window; the page is Take(limit) beside it as shown"),
    ];

    /// <summary>A <c>total_*</c> key assigned a collection's count — not a comparison on one
    /// (<c>durations.Count &gt; 0 ? …</c>) and not a predicate count (<c>.Count(r =&gt; …)</c>).</summary>
    private static readonly Regex TotalFromCount = new(
        @"\btotal_\w+\s*=\s*[\w.]+\.(?:Count|Length)\b(?!\s*[><=!(])", RegexOptions.Compiled);

    [Fact]
    public void EveryTotalAssignedFromACount_IsInTheWholeSetInventory()
    {
        var examined = 0;
        var found = new List<(string File, string Tool, string Assignment)>();
        foreach (var (file, tool, span, _) in ToolMethods())
        {
            examined++;
            foreach (Match hit in TotalFromCount.Matches(StripComments(span)))
            {
                found.Add((file, tool, Regex.Replace(hit.Value, @"\s+", " ")));
            }
        }

        var rostered = TotalsAssignedFromAWholeSetCount.Select(t => (t.File, t.Tool, t.Assignment)).ToHashSet();
        Assert.True(examined >= ToolBodyFloor, $"only {examined} tool methods were examined across both SKUs; the marker has stopped matching");
        /* One direction (#5950): a NEW total_* assigned from a Count fails by name; a rostered entry whose
           assignment has since been fixed is harmless. */
        var newTotals = found.Where(f => !rostered.Contains(f)).ToList();
        Assert.True(newTotals.Count == 0,
            "a total_* is assigned from a Count that is not in the whole-set inventory (prove the set is whole, or rename *_returned): ["
            + string.Join("; ", newTotals.Select(f => $"{f.File} {f.Tool}: {f.Assignment}")) + "]");
    }

    [Fact]
    public void TheTotalDiscriminator_FlagsACountUnderATotalName_AndPassesAComparisonAndAPredicate()
    {
        Assert.Matches(TotalFromCount, "                total_events = rows.Count,");
        Assert.Matches(TotalFromCount, "                total_count = list.Count,");
        Assert.DoesNotMatch(TotalFromCount, "            total_duration_ms = durations.Count > 0 ? durations.Sum() : (long?)null,");
        Assert.DoesNotMatch(TotalFromCount, "                total_answered = rows.Count(r => r.SkippedReason is null),");
        Assert.DoesNotMatch(TotalFromCount, "                events_returned = page.Count,");
    }

    /* ───────────────────────── rule: refuse — the timestamp arm (non-Exact TryParse) ───────────────────────── */

    /// <summary>
    /// The general (non-<c>Exact</c>) <c>DateTime.TryParse</c> calls left in either SKU's tool sources. Both
    /// carry <c>InvariantCulture</c> and <c>AdjustToUniversal | AssumeUniversal</c>, so they read a UTC
    /// instant deterministically — the #3641 defect was a bare <c>TryParse</c> under the host culture — but
    /// they accept every shape the framework parser does rather than the <c>AsOfFormats</c> allowlist
    /// <c>McpHelpers.ResolveAsOf</c> refuses against. Shrink-only for the vocabulary lane: the file is another
    /// lane's tonight, and the fix is the allowlist.
    /// </summary>
    public static readonly string[] GeneralTimestampParsesWithUtcStyles =
    [
        "DarlingMcpAlertTools.cs BuildMuteRuleUpdate",
        /* #9639: Lite's create_mute_rule and update_mute_rule parse their expiry here, under the same invariant UTC styles. */
        "McpAlertTools.MuteRules.cs TryParseUtc",
        /* #6400: save_environment_profile's expected_modified_at, parsed under invariant UTC styles like the web profile route's. */
        "DarlingMcpInvestigationFeedbackTools.cs SaveEnvironmentProfile",
        /* #4734: create_mute_rule's body moved into CreateMuteRuleOver (the tool hands it the Postgres-backed
           store), so the expires_at parse, unchanged, is found under the new method name. */
        "DarlingMcpAlertTools.cs CreateMuteRuleOver",
        /* #6231: set_quiet_window's end and start, parsed under invariant UTC styles like create_mute_rule's expires_at. */
        "DarlingMcpQuietWindowTools.cs TryParseUtc",
        /* #7414: the claim-free agent create parses expires_at itself, under the same invariant UTC styles, to judge the 7 day bound. */
        "DarlingMcpAgentMuteDirect.cs CreateAsync",
        /* #9485: declare_change_window parses starts_at and ends_at under the same invariant UTC styles. */
        "DarlingMcpChangeWindowWriteTools.cs TryParseInstant",
    ];

    private static readonly Regex GeneralTimestampParse = new(
        @"\bDateTime(?:Offset)?\.(?:Try)?Parse\(", RegexOptions.Compiled);

    /// <summary>
    /// No tool source on either SKU parses a timestamp with the general parser under the host culture, and
    /// the general parses that DO carry the UTC styles are exactly the roster. Bound: whole tool files
    /// (parse helpers live below the tools), strings and comments stripped for the call, the call's own
    /// argument list read for the styles; the site is named by the enclosing tool or member.
    /// </summary>
    [Fact]
    public void NoToolParsesATimestampUnderTheHostCulture_AndNoNewGeneralParseAppears()
    {
        var found = new List<string>();
        var offenders = new List<string>();
        var files = 0;

        foreach (var (file, source) in ToolSources())
        {
            files++;
            var code = CSharpSourceWalker.StripCommentsAndStrings(source);
            foreach (Match call in GeneralTimestampParse.Matches(code))
            {
                var arguments = CSharpSourceWalker.BraceBalanced(code.Replace('(', '{').Replace(')', '}'), call.Index + call.Length - 1);
                var site = $"{file} {EnclosingMember(code, call.Index)}";
                found.Add(site);
                if (!arguments.Contains("DateTimeStyles.AdjustToUniversal", StringComparison.Ordinal)
                    || !arguments.Contains("DateTimeStyles.AssumeUniversal", StringComparison.Ordinal)
                    || !arguments.Contains("CultureInfo.InvariantCulture", StringComparison.Ordinal))
                {
                    offenders.Add(site);
                }
            }
        }

        Assert.True(files >= 60, $"only {files} tool files were read across both SKUs");
        Assert.True(offenders.Count == 0,
            "these sites parse a timestamp under the host culture or without the UTC styles — 01/02/2026 reads as two different days on two hosts: " + string.Join("; ", offenders));
        var newParses = found.Except(GeneralTimestampParsesWithUtcStyles, StringComparer.Ordinal).Order().ToList();
        Assert.True(newParses.Count == 0,
            "a general DateTime.TryParse site is not in the allowlist: [" + string.Join(", ", newParses) + "]");
    }

    /// <summary>The shared parsers are the allowlisted shape: <c>ResolveAsOf</c> refuses what the framework
    /// parser would accept, which is the whole point of an allowlist.</summary>
    [Fact]
    public void TheSharedTimestampParsers_RefuseWhatTheGeneralParserAccepts()
    {
        Assert.Null(McpHelpers.ResolveAsOf("2026-08-18T14:30:00Z", out var accepted));
        Assert.Equal(new DateTime(2026, 8, 18, 14, 30, 0, DateTimeKind.Utc), accepted);
        Assert.NotNull(McpHelpers.ResolveAsOf("08/18/2026 14:30", out _));
        Assert.NotNull(McpHelpers.ResolveAsOf("18 Aug 2026", out _));
        Assert.True(DateTime.TryParse("08/18/2026 14:30", CultureInfo.InvariantCulture,
            DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out _),
            "the control: the general parser under invariant UTC styles accepts the shape the allowlist refuses — that acceptance is what the roster above inventories");
    }

    /* ───────────────────────── rule: one vocabulary — severity words ───────────────────────── */

    /// <summary>The canon, executed off its sources of truth: the enum tokens and the two label helpers agree
    /// on the spelling, and the daily band's no-verdict token has no space in it.</summary>
    [Fact]
    public void TheBandCanon_IsWhatTheSharedClassifiersSpell()
    {
        Assert.Equal("Warning", AgTopology.SeverityLabel(HealthSeverity.Warning));
        Assert.Equal("Critical", ServerHealthClassifier.BandLabel(FleetHealthBand.Critical));
        Assert.Equal("Healthy", HealthSeverity.Healthy.ToString());
        Assert.Equal("Unknown", HealthSeverity.Unknown.ToString());
        Assert.Equal("NoData", DailyHealthBand.NoData.ToString());
        Assert.Equal("Offline", FleetHealthBand.Offline.ToString());
    }

    /// <summary>
    /// <c>CRITICAL</c> in the plan-cache rule is a rung of a LEVEL scale, not a band. Both SKUs and the Viewer share
    /// the one rule (#7445), so the four rungs are executed at each boundary rather than read from two sources.
    /// Moving one rung to <c>Critical</c> would leave <c>Critical / HIGH / MEDIUM / NORMAL</c>, a scale in two cases,
    /// which is the defect this file exists to prevent.
    /// </summary>
    [Fact]
    public void ThePlanCacheBloatLevel_IsOneScaleOnBothSkus_AndNotABand()
    {
        Assert.Equal("CRITICAL", PlanCacheBloatRule.Classify(100, 900, 100, 51, 200).Level);
        Assert.Equal("HIGH", PlanCacheBloatRule.Classify(100, 900, 100, 31, 200).Level);
        Assert.Equal("MEDIUM", PlanCacheBloatRule.Classify(100, 900, 100, 21, 200).Level);
        Assert.Equal("NORMAL", PlanCacheBloatRule.Classify(100, 900, 100, 20, 200).Level);
        Assert.Equal("NORMAL", PlanCacheBloatRule.Classify(0, 0, 0, 0, 0).Level);
    }

    /// <summary>
    /// <c>warning</c> in the wraparound tool is a TIER of a token ladder whose neighbours carry the tier as a
    /// prefix and the reason as the rest — executed at each boundary — not a lower-case band. The same family
    /// on the autovacuum and slot tools spells every non-<c>ok</c> rung with a reason; the wraparound ladder's
    /// warning rung is the one bare tier in the family, and that is a rename for the maintainer's ruling, not
    /// a case fix.
    /// </summary>
    [Fact]
    public void TheLadderTier_IsAPrefixOfATokenFamily_NotABand()
    {
        Assert.Equal("ok", DarlingMcpPgWraparoundTools.Classify(10.0, 20.0));
        Assert.StartsWith("info_", DarlingMcpPgWraparoundTools.Classify(10.0, 100.0), StringComparison.Ordinal);
        Assert.Equal("warning", DarlingMcpPgWraparoundTools.Classify(60.0, 100.0));
        Assert.StartsWith("critical_", DarlingMcpPgWraparoundTools.Classify(80.0, 100.0), StringComparison.Ordinal);
        Assert.StartsWith("critical_", DarlingMcpPgWraparoundTools.Classify(99.0, 100.0), StringComparison.Ordinal);

        Assert.StartsWith("warning_", DarlingMcpPgAutovacuumTools.Classify(false, 2.5, false), StringComparison.Ordinal);
        Assert.StartsWith("critical_", DarlingMcpPgAutovacuumTools.Classify(false, 10.0, null), StringComparison.Ordinal);
        Assert.StartsWith("warning_", DarlingMcpPgSlotTools.Classify("extended", true, null), StringComparison.Ordinal);
        Assert.StartsWith("critical_", DarlingMcpPgSlotTools.Classify("lost", false, null), StringComparison.Ordinal);
    }

    /* ───────────────────────── plumbing ───────────────────────── */

    /// <summary>The tool name or member name enclosing <paramref name="position"/> in stripped code: the last
    /// <c>[McpServerTool(Name = "…")]</c> marker or member-indent declaration before it.</summary>
    private static string EnclosingMember(string code, int position)
    {
        var best = "(file scope)";
        var bestIndex = -1;
        foreach (Match m in Regex.Matches(code, @"\n    (?:public|internal|private)\s+(?:static\s+)?(?:async\s+)?[\w<>\[\]?,. ()]+?\s+(\w+)\s*\("))
        {
            if (m.Index < position && m.Index > bestIndex)
            {
                bestIndex = m.Index;
                best = m.Groups[1].Value;
            }
        }

        return best;
    }

    /// <summary>Comments removed, string literals kept — the page census's <c>Strip</c>.</summary>
    private static string StripComments(string source) =>
        Regex.Replace(Regex.Replace(source, @"/\*.*?\*/", string.Empty, RegexOptions.Singleline), @"//[^\n]*", string.Empty);
}
