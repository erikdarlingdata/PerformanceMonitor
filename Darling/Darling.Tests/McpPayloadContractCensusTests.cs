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
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.RegularExpressions;
using ModelContextProtocol.Server;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// #3653 (from #3541): the eleven-rule MCP payload contract, the four rules that were sentences rather than
/// tests, and what a census can honestly say about each. Five rules were already pinned when this file was
/// written — the page dialect (<see cref="McpPageContractTests"/>), percent denominators
/// (<c>DarlingMcpPgPercentDenominatorTests</c>), latest-is-a-time (<see cref="McpLatestSnapshotStampTests"/>),
/// zero-is-a-measurement (<c>McpZeroIsAMeasurementTests</c>), filters-in-the-query
/// (<c>McpFilterSemanticsLivePostgresTests</c> and the A13 region of the page census) — and "writes report
/// what happened" is pinned per write tool by #3615 (<c>DarlingMcpServerAdminToolsSurfaceTests</c>:
/// <c>EveryAddStatus_HasExactlyOneSummaryCounter_AndNoCounterIsUnnamed</c>,
/// <c>Aggregate_CountsEveryResultOnce_AndTheCountersSumToRequested</c>). This file takes the remainder:
///
/// <list type="bullet">
/// <item><b>errors one shape</b> — census-able as "every catch returns through ONE helper", and pinned that
/// way: every <c>catch</c> in every tool body on both SKUs returns <c>McpHelpers.FormatError</c>, which since
/// #3653 Q11 is the <c>{"status":"error", message, hints}</c> JSON envelope (a WIRE CHANGE for the 214 tools
/// that answered with the bare sentence <c>Error during …</c> until then). The history this file used to
/// carry as an inventory: the shared shapes were TWO — the bare sentence on every Lite file and every SQL
/// Server-family Darling file, <c>McpHelpers.Status("error", "Reading X failed: …")</c> on 21 PostgreSQL-side
/// files — and a <c>status</c>-keyed client read the first group's failures as successful text. The one ad-hoc
/// site (<c>list_servers</c>) went through <c>FormatError</c> in the vocabulary lane; the ruling then routed
/// the 30 PostgreSQL-side catches through the same helper, so ONE helper owns the shape AND the grammar, the
/// file-grain inventory (<c>FilesReturningTheJsonErrorEnvelope</c>) is retired, and a direct
/// <c>Status("error", …)</c> inside a catch is now classified AD-HOC — it is the retired dialect coming back,
/// and it fails by name. The envelope is executed here as a positive control, not trusted from its
/// doc comment. <b>And the refusal is the fourth outcome, with its own word (#3739):</b> every value a tool
/// hands back through the <c>if (error != null) return error;</c> idiom — the resolver's miss, a validator's
/// refusal, roughly four hundred sites on both SKUs — is <c>McpHelpers.Refusal</c>'s <c>{"status":"invalid",
/// message, hints.parameter}</c> envelope, built in the handful of PRODUCERS rather than at the sites; the
/// census below walks every guarded pass-through to the value it passes and requires the producer to be a
/// shared one, walks every bare-string return in a tool body into an exact roster, and holds that the
/// failure word <c>error</c> has exactly one producer (<c>FormatError</c>) so a refusal can never wear it again
/// — which is how nine PostgreSQL refusals (the issue counted seven; two more split the literal across a line break) answered HTTP 500 for a bad <c>limit</c> between #3719 and #3739.</item>
/// <item><b>refuse what you cannot honor</b> — census-able: every bounded parameter reaches a shared validator
/// (<c>McpHelpers.ValidateDaysBack</c> now covers the day-grained span, so the inline-refusal roster is
/// empty), and no parameter is clamped against a ceiling. The <c>Math.Abs</c> arm is
/// <c>McpPageContractTests.NoTool_ReadsAParameterAsItsAbsoluteValue_OnEitherSku</c> and is not repeated here.</item>
/// <item><b>name = truth</b> — NOT mechanically pinnable in general; two greps approximate it and are pinned
/// as inventories: every <c>total_*</c> assigned from a <c>.Count</c> names a WHOLE set (rostered, each with
/// the set it counts), and every reader anchored on <c>MAX(collection_time)</c> projects the anchor so a
/// stamp is possible (two rostered exceptions). The rest of the rule — does the key say what the number
/// is — is a review-checklist item, and this file says so rather than pretending a regex reads meaning.</item>
/// <item><b>one vocabulary</b> — collapsed and CLASSIFIED (#3653 A15/A16, the vocabulary lane): the page cut
/// has one spelling (<c>truncated</c>, observed) and the keys that are not page cuts are rostered by class
/// with the reason each keeps its name (a second bound, a source-side cut, the withheld summary, a homonym);
/// the band canon is one spelling (PascalCase) and every other severity-word literal is rostered with the
/// vocabulary it actually belongs to; and every statement-terminal literal <c>LIMIT</c> is inventoried. Each
/// roster is an equality that fails when a spelling appears or disappears without the roster moving. The
/// residue the vocabulary lane left — <c>truncated</c> carrying two facts, the page cut and, on the #2364 trend
/// family and <c>get_query_store_top</c>, the WINDOW floor (the store's retention did not reach the whole
/// window) — is resolved by #3653 item 17: the window floor is <c>window_truncated</c> on both SKUs, classified
/// below as the second bound it is, and <see cref="TheWindowFloor_IsSpelledWindowTruncated_BesideItsReach_AndNeverBareTruncated_OnBothSkus"/>
/// fails a bare <c>truncated</c> written beside <c>effective_hours_back</c> by file and line.
/// <b>Residue, stated rather than hidden:</b> the PostgreSQL severity-token
/// ladder (<c>ok / info_* / warning[_*] / critical_*</c>) is a different vocabulary from the band, and folding
/// it in is a reshape (band + reason) for the maintainer; <c>shown</c> survives beside an honest total because
/// four <c>PgTarget*</c> tests read it and that fence stands.</item>
/// </list>
///
/// <para>Every fact states the bound it rests on, in the idiom the sibling censuses use: the population it
/// sweeps, the floor that proves the marker still matches, and the roster it compares against. Rosters are
/// EQUALITIES, not subsets — a hit that vanishes without leaving the roster is as red as a new one, because a
/// roster nobody shrinks is a widened exemption (<see cref="McpLatestSnapshotStampTests"/>' rule). Darling's
/// tools are read from source rather than reflected because Lite's must be, and one method for both SKUs is
/// one scope for both.</para>
///
/// <para>Files whose names carry <c>ForcePlan</c> are outside every sweep here by standing decision, not by
/// allowance: the force-plan bot is not this campaign's to census.</para>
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
    /// build one outside <c>FormatError</c> — see <see cref="TheFailureWord_HasOneProducer_OnBothSkus"/>),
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
    /// The bare STRING returns left in a tool body on either SKU — a <c>return "…";</c> or <c>return $"…";</c>
    /// whose value reaches the wire as prose where every other outcome is JSON — with the reason each
    /// survives. #3739 shaped every REFUSAL as <c>McpHelpers.Refusal</c>'s <c>invalid</c> envelope (in the
    /// producers: the validators, both resolvers, the web dispatch's missing-parameter arm, and the handful of
    /// tools that refuse a parameter of their own inline), so what is left here is not a refusal at all: one
    /// MISS sentence that predates the four miss words and belongs to #3703's lane, not this one. The roster is
    /// exact so a new bare sentence fails by name — a refusal is <c>Refusal(parameter, sentence)</c>, a miss is
    /// <c>Status(word, sentence)</c>, and a tool body has no third way to say no.
    /// </summary>
    public static readonly (string File, string Tool, string Sentence, string WhyItSurvives)[] BareSentenceReturns =
    [
        ("McpPlanTools.cs", "analyze_query_store_plan", "Could not find connection details for server",
            "a resolved server whose connection details are gone from the manager between resolve and read — the request was fine, so not `invalid`; an `unavailable` miss for #3703's lane"),
    ];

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

    /// <summary>A file's strings-blanked code and its comments-blanked, literals-kept text, walked once per file text
    /// rather than once per tool the file declares: <see cref="ToolMethods"/> hands every tool of a file the same
    /// source string, so the walk is keyed on that instance.</summary>
    private static readonly ConditionalWeakTable<string, Tuple<string, string>> StrippedSources = new();

    private static (string Code, string Text) Stripped(string source)
    {
        var entry = StrippedSources.GetValue(source, text =>
        {
            var code = CSharpSourceWalker.StripCommentsAndStrings(text);
            return Tuple.Create(code, StripCommentsPreservingLength(text, code));
        });
        return (entry.Item1, entry.Item2);
    }

    /// <summary>Comments blanked, code AND string literals kept, every offset unchanged: the strings-blanked
    /// text from the walker with each literal's bytes written back at the offset the walker reports for it.
    /// Built on the walker's two entry points rather than a regex of its own so a delimiter the walker
    /// understands cannot desynchronise this from <paramref name="code"/>.</summary>
    private static string StripCommentsPreservingLength(string span, string code)
    {
        var buffer = code.ToCharArray();
        foreach (var (start, body) in CSharpSourceWalker.StringLiteralBodies(span))
        {
            /* The opening delimiter sits just before the body; the walker blanks delimiters with the text, so
               restore from one before the body to one past it — clamped, because a raw literal's delimiter is
               longer than one quote and this only needs the FIRST quote back for the StartsWith tests. */
            for (var i = Math.Max(0, start - 2); i < start; i++)
            {
                if (span[i] is '"' or '$' or '@')
                {
                    buffer[i] = span[i];
                }
            }

            var to = Math.Min(span.Length, start + body.Length + 1);
            for (var i = start; i < to; i++)
            {
                buffer[i] = span[i];
            }
        }

        return new string(buffer);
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

    /// <summary>
    /// The Darling reader SQL constants whose outer statement anchors on <c>= (SELECT MAX(collection_time |
    /// capture_time) …)</c> — a latest-snapshot read — and do NOT project the anchor column, so the tool above
    /// them cannot stamp the snapshot's time (#3541 A10, "latest is a time"). Two, both known:
    /// <c>IndexUsageSql</c> is the object-stats residual (get_index_usage, still unstamped)
    /// already holds, and <c>IndexUsageMatchCountSql</c> is a <c>COUNT(*)</c> over the same anchor with no row
    /// to stamp.
    ///
    /// <para><b>This roster GREW once, in #3879, and #3880 shrank it back by ruling.</b> It is written
    /// shrink-only, on the reasoning that a read either projects its anchor or is waiting for the A10 lane to
    /// stamp it. <c>IndexLockingSql</c> was invisible to this census before #3878 for a reason that was itself
    /// the defect: its anchor was a per-<c>database_name</c> <c>MAX(collection_time)</c> group inside a CTE,
    /// and this scan deliberately ignores an anchor below depth zero because such an anchor picks a SET rather
    /// than a snapshot. That was exactly true of the old shape — it picked one row per name the store had ever
    /// seen, which is why a database renamed away was returned forever (#3876). Anchoring it on the server's
    /// newest capture made it a snapshot read for the first time, so the census saw it and asked the standing
    /// question, and #3879's lane answered with a roster row on the pre-existing-debt argument: its two
    /// neighbours are unstamped too, and all three would leave together when A10 stamped the family.
    /// <b>Erik ruled the other way</b> (#3880): a read that has just become one honest instant can say WHICH
    /// instant, so stamp it rather than roster it. <c>IndexLockingSql</c> projects <c>ios.collection_time</c>,
    /// <c>get_object_locking</c> publishes <c>captured_at</c> on both SKUs, and this list went back to the two
    /// entries it held before #3879 — the shrink-only direction restored, with the growth episode kept on the
    /// record here rather than quietly erased.</para>
    ///
    /// <para><b>It grew again in #5069, to three, and #5070 shrank it back to two.</b> The growth was not a read
    /// becoming unstamped: the FinOps Storage Growth index drill (<c>ObjectIndexDetailSql</c>) moved into the Storage
    /// <c>FinOps</c> subfolder in #5050, and this census could not see it until #5069 made the reader scan recursive.
    /// #5070 projects its anchor and <c>get_finops</c> <c>storage_growth</c> publishes it at the indexes level as
    /// <c>captured_at</c>, so the row left this list.</para>
    ///
    /// <para>The original two are not the same kind of gap. <c>IndexUsageSql</c> is a genuine A10 residual:
    /// projecting its anchor and stamping <c>get_index_usage</c> is the same small edit #3880 made next door,
    /// and it is available whenever the family is taken. <c>IndexUsageMatchCountSql</c> is structural — a
    /// scalar <c>COUNT(*)</c> has no row for a stamp to ride on, so it leaves this list only if it ever
    /// returns the anchor beside its count.</para>
    /// </summary>
    public static readonly string[] LatestAnchoredReadsWithoutTheirStamp =
    [
        "DarlingObjectStatsReader.cs IndexUsageMatchCountSql",
        "DarlingObjectStatsReader.cs IndexUsageSql",
    ];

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

    /* ───────────────────────── rule: one vocabulary — the classification ───────────────────────── */

    /// <summary>
    /// <b>The cut vocabulary, classified (#3653 A15/A16).</b> #3699 inventoried fourteen payload keys that speak
    /// about a cut and left the question of which were dialects of one fact and which were different facts to
    /// this lane. Read from the source, they are five things, and the rosters below say which is which so the
    /// census can assert the CLASSIFICATION rather than a flat list:
    ///
    /// <list type="bullet">
    /// <item><b>The page cut</b> — the tool returned fewer rows than exist because of the caller's cap (or a
    /// read cap of its own). ONE spelling: <c>truncated</c>, OBSERVED off a <c>cap + 1</c> fetch
    /// (<c>McpHelpers.BoundPage</c>), beside the page's count under a <c>*_returned</c> name (#3594). Four
    /// PostgreSQL tools spelled it <c>limit_reached = x.Count &gt;= limit</c> (an inference, not an
    /// observation — a population of exactly <c>limit</c> read as cut) and the autovacuum tool's run history
    /// spelled it <c>history_capped = runs.Count &gt;= RunsReadPerTable</c>, the same inference against a
    /// collector constant; <c>get_analysis_findings</c> on both SKUs inferred its <c>truncation_note</c> from
    /// <c>&gt;= WindowCoveringLimit</c>. All six now fetch one past the cap and publish <c>truncated</c>; the
    /// two retired spellings are named in <see cref="RetiredCutSpellings"/> so their return is a specific
    /// failure, not a generic one.</item>
    /// <item><b>A second bound in the same payload</b> — <see cref="SecondBoundCutKeys"/>: <c>get_blocking</c> /
    /// <c>get_deadlocks</c> under a <c>dedup_key</c> scan the window up to a stated ceiling BEFORE the page is
    /// cut, and the two cuts are two facts a caller acts on differently (raise <c>limit</c>, or narrow the
    /// window). The second is spelled <c>&lt;bound&gt;_truncated</c>, observed the same way. <b>The WINDOW
    /// floor is the other member of this class (#3653 item 17):</b> on the #2364 / #2353 trend family
    /// (<c>get_query_trend</c>, the duration-trend trio, both SKUs) and on <c>get_query_store_top</c> the bound
    /// is the store's REACH — the served series begins later than the requested start because the tier that
    /// answered no longer holds the window's head — published beside <c>effective_start</c> /
    /// <c>effective_hours_back</c> and observed off the head of the served series against the shared
    /// ninety-minute slack (<c>DarlingTrendReader.TruncationSlack</c> / <c>McpQueryTools.TruncationSlack</c>),
    /// not off a <c>cap + 1</c> fetch, because no cap is involved: nothing the caller sends changes it. Until
    /// #3653 it rode under the page dialect's <c>truncated</c>, and a client that had learned that spelling read
    /// "raise the limit" off a fact no limit changes. It is <c>window_truncated</c> now, and the census below
    /// holds the two facts apart rather than trusting the roster alone.</item>
    /// <item><b>The prose beside the flag</b> — <see cref="CutNoteKeys"/>: <c>truncation_note</c> is the
    /// <c>*_note</c> idiom every disclosure on the surface uses, null when nothing was cut. Three tools carry
    /// it; on <c>get_query_store_top</c> the flag it explains is <c>window_truncated</c>, the #2364 WINDOW floor
    /// (the store's raw retention did not reach the whole window) — the note keeps its name because it is the
    /// prose for THIS flag and <c>*_note</c> is the idiom, not because the flag is a page cut.</item>
    /// <item><b>Source-side cuts</b> — <see cref="SourceSideCutKeys"/>: the capture, the chain or the text was
    /// cut BEFORE the store, by the collector. They keep their names because they are true and different: a
    /// caller can do nothing about them by re-paging, and folding them into <c>truncated</c> would tell that
    /// caller to raise a limit that changes nothing.</item>
    /// <item><b>A field-level response-budget preview</b> — <see cref="FieldPreviewCutKeys"/>: #4198 sizes
    /// each tool's DEFAULT answer under the shared 32 KB <c>McpResponseBudget.DefaultBytes</c> by previewing
    /// one wide field (query text, a plan fragment, a deadlock graph, an error message) rather than the page —
    /// unlike a source-side cut, a caller CAN get the rest, with an opt-in argument (<c>get_deadlock_detail</c>'s
    /// <c>full_graph</c>; <c>get_active_queries</c> and <c>get_store_query_stats</c> both take
    /// <c>full_text</c>, the same name — get_active_queries' own was renamed from <c>full_query_text</c> to
    /// match; <c>get_collection_log</c> uses <c>full_text</c> for its <c>error_message</c> preview).</item>
    /// <item><b>The withheld summary</b> — <see cref="WithheldSummaryKeys"/>: #3594's own vocabulary for a
    /// reach verdict that withholds a figure rather than publishing a page's count under a whole's name.</item>
    /// </list>
    ///
    /// <para>Five more keys the inventory's regex caught are NOT about a cut flag at all and are excluded by name
    /// with the reason (<see cref="CutHomonyms"/>): <c>is_partial</c> is a PARTIAL INDEX (<c>CREATE INDEX …
    /// WHERE</c>), <c>partial_count</c> counts logging-audit facets whose verdict is <c>partial</c>, and
    /// <c>partial</c> on <c>get_store_metrics</c>' daily growth marks the day still in progress (#4734). And one
    /// page count survives under a neutral noun (<see cref="PageCountsUnderANeutralNoun"/>): <c>shown</c>
    /// beside an honest whole <c>total_*</c> on the health-parser, default-trace and analysis-facts tools —
    /// the cut is exact (<c>total − shown</c>) and disclosed by the pair, and its rename to <c>*_returned</c> +
    /// <c>truncated</c> is fenced tonight: four <c>PgTarget*</c> test files read <c>shown</c> off
    /// <c>get_analysis_facts</c>, and that fence is a standing decision, not this lane's to cross.</para>
    ///
    /// <para>Every roster is an EQUALITY on both the key and the files that emit it. A fifteenth spelling
    /// fails with the class it should have joined; a rostered key that leaves a file fails until the roster
    /// follows it. Swept over whole tool sources, because several are emitted from wire-shape builders below
    /// the last tool.</para>
    /// </summary>
    public static readonly (string Key, string[] Files, string WhatWasCut)[] SecondBoundCutKeys =
    [
        ("precondition_held_truncated", ["DarlingMcpCollectorReadinessTools.cs"],
            "#9880: get_collector_readiness's precondition_held groups (one per collector and status) are kept whole and cut from the end of their order only when the per-server summaries and the groups are over the response budget with a single waiting row, observed off the serialized answer, beside the waiting rows' own truncated and budget_truncated — two bounds in one payload, the second spelled <bound>_truncated; budget_note says how many groups were left off"),
        ("predicates_truncated", ["DarlingMcpPgIndexCandidateTools.cs"],
            "#12277: get_pg_index_candidates reads at most MaxPredicates (5000) pg_qualstats predicate rows, busiest by rows filtered, and fetches one more to see the cut, so the cut is exact. The summary carries it, beside the candidate list's own truncated, so the key is spelled <bound>_truncated; the qualstats source repeats it as truncated and cap"),
        ("indexes_truncated", ["DarlingMcpStoreTableHealthTools.cs"],
            "#8787: get_store_table_health's indexes section is capped at top, beside the tables section's own truncated — two bounds in one payload, the second spelled <bound>_truncated"),
        ("partition_index_coverage_truncated", ["DarlingMcpStoreTableHealthTools.cs"],
            "#8787: get_store_table_health's partition_index_coverage list is capped at top, a third bound beside the tables section's truncated and the indexes section's indexes_truncated, observed off the row count"),
        ("marks_truncated", ["DarlingMcpPerfCastSavedTools.cs"],
            "#10531: get_saved_perfcast_projections lists at most MaxMarksRead (500) PerfCast marks of resolved per server, newest activity first, beside marks_total, the server's whole mark count read with count(*) OVER (), so the cut is exact. The list answer carries it, beside the page's own truncated. The marks are a bound of their own beside the projections, so the key is spelled <bound>_truncated"),
        ("projections_truncated", ["DarlingMcpPerfCastSavedTools.cs"],
            "#10531: get_saved_perfcast_projections lists at most MaxListed (50) saved PerfCast projections per server, newest first, beside projections_total, the server's whole count read with count(*) OVER (), so the cut is exact. The list answer carries it, beside marks_truncated and the page's own truncated, so the key is spelled <bound>_truncated"),
        ("databases_truncated", ["DarlingMcpFinOpsTools.IndexAnalysis.cs"],
            "get_finops index_analysis' per-database roll-up list is capped at MaxIndexAnalysisDatabases (13), beside the recommendation list's own truncated — two bounds in one payload, the second spelled <bound>_truncated"),
        ("tables_truncated", ["DarlingMcpPgAutovacuumTools.cs"],
            "#12362: get_pg_autovacuum_health's recommendations section names at most RecommendationTableCap (50) tables behind their triggers, worst first, observed off a cap + 1 fetch, beside the page's own truncated for the tables list - two bounds in one payload, the second spelled <bound>_truncated"),
        ("points_truncated", ["DarlingMcpQueryStoreHistoryTools.cs"],
            "#5234: get_query_store_query_history's per-interval points[] is capped at MaxPoints (150) and a byte budget, keeping the NEWEST points, observed off the fetched row count; plans[] is capped separately (plans_truncated) — two bounds in one payload, the second spelled <bound>_truncated"),
        ("plans_truncated", ["DarlingMcpQueryStoreHistoryTools.cs"],
            "#5234: get_query_store_query_history's per-plan plans[] roll-up is capped at MaxPlans (20), the longest by total duration, beside the per-interval points[] bound (points_truncated) — two bounds in one payload, the second spelled <bound>_truncated"),
        ("known_patterns_truncated", ["DarlingMcpAlertTools.cs"],
            "#6334: get_alert_history's per-row known_patterns[] (the operator's known-pattern entries matching that alert) is capped at MaxPerAlertRow (5), the rest left off; observed off the matched count, per row, beside the page's own truncated — two bounds in one payload, the second spelled <bound>_truncated"),
        ("scan_truncated", ["DarlingMcpBlockingTools.cs", "DarlingMcpQueryTagRollupTools.cs"],
            "the dedup_key fingerprint scan's ceiling (FingerprintScanCeiling) and #5983's get_resource_use_by_tag deadlock-graph scan ceiling (DeadlockScanCeiling), observed off a ceiling + 1 fetch, beside the page's own truncated — two bounds in one payload, the second spelled <bound>_truncated"),
        ("processes_truncated", ["DarlingMcpBlockingTools.cs"],
            "get_deadlock_detail's processes[] is cut by two bounds, the per-deadlock cap DarlingDeadlockProcessRows.MaxProcessesPerDeadlock (12) and the default page's shared row budget (DefaultPageRowBudget, 24); the rows cut from one deadlock are counted beside it. Unlike the boolean <bound>_truncated keys around it, processes_truncated is a COUNT (0 when nothing was cut), kept under this name because it is the per-deadlock twin of the page's truncated and a reader looks for it beside processes"),
        ("window_truncated", ["DarlingMcpAgentAlertTools.cs", "DarlingMcpAlertTools.cs", "DarlingMcpBlockingTools.cs", "DarlingMcpClientTimeoutTools.cs", "DarlingMcpConfigHistoryTools.cs", "DarlingMcpCustomAlertTools.cs", "DarlingMcpDataTools.cs", "DarlingMcpDefaultTraceTools.cs", "DarlingMcpFinOpsTools.ApplicationConnections.cs", "DarlingMcpFinOpsTools.DatabaseResources.cs", "DarlingMcpFinOpsTools.HighImpact.cs", "DarlingMcpFinOpsTools.Optimization.cs", "DarlingMcpFleetTools.cs", "DarlingMcpHealthParserTools.cs", "DarlingMcpIdentityCapacityTools.cs", "DarlingMcpJobTools.cs", "DarlingMcpLatchSpinlockTools.cs", "DarlingMcpLongQueryTools.cs", "DarlingMcpMemoryGrantTools.cs", "DarlingMcpPgAutovacuumTools.cs", "DarlingMcpPgBlockingTools.cs", "DarlingMcpPgCpuUtilizationTools.cs", "DarlingMcpPgCronTools.cs", "DarlingMcpPgDatabaseTools.cs", "DarlingMcpPgDeadlockTools.cs", "DarlingMcpPgAutovacuumWorkersTools.cs", "DarlingMcpPgDiskUsageTools.cs", "DarlingMcpPgIndexCandidateTools.cs", "DarlingMcpPgIndexGapsTools.cs", "DarlingMcpPgHostStatsTools.cs", "DarlingMcpPgIndexUsageTools.cs", "DarlingMcpPgInstanceEventsTools.cs", "DarlingMcpPgIoTools.cs", "DarlingMcpPgKernelStatsTools.cs", "DarlingMcpPgLogEventTools.cs", "DarlingMcpPgPlanTools.cs", "DarlingMcpPgPredicateTools.cs", "DarlingMcpPgReplicationStatsTools.cs", "DarlingMcpPgSequenceCapacityTools.cs", "DarlingMcpPgServerStateTools.cs", "DarlingMcpPgSessionStatesTools.cs", "DarlingMcpPgSlotTools.cs", "DarlingMcpPgStandbyStatsTools.cs", "DarlingMcpPgStatementTools.cs", "DarlingMcpPgSubscriptionTools.cs", "DarlingMcpPgTableBloatTools.cs", "DarlingMcpPgWaitSamplingTools.cs", "DarlingMcpPgWaitTools.cs", "DarlingMcpPgWraparoundTablesTools.cs", "DarlingMcpPgWraparoundTools.cs", "DarlingMcpPgXminTools.cs", "DarlingMcpPlanCorrectionTools.cs", "DarlingMcpQueryHeatmapTools.cs", "DarlingMcpQueryStoreAbortsTools.cs", "DarlingMcpQueryStoreClutterTools.cs", "DarlingMcpQueryStoreHistoryTools.cs", "DarlingMcpQueryStoreRegressionTools.cs", "DarlingMcpQueryTagRollupTools.cs", "DarlingMcpSchemaTools.cs", "DarlingMcpServerTrendTools.cs", "DarlingMcpSessionTools.cs", "DarlingMcpStoreQueryHistoryTools.cs", "DarlingMcpTools.cs", "DarlingMcpTrendTools.cs", "DarlingMcpWhoDroveItTools.cs", "DarlingMcpWindowNotice.cs", "DarlingQueryTagRollupRouting.cs", "McpBlockingTools.cs", "McpClientTimeoutTools.cs", "McpConfigHistoryTools.cs", "McpDefaultTraceTools.cs", "McpHealthParserTools.cs", "McpHealthTools.cs", "McpLongQueryTools.cs", "McpMemoryTools.cs", "McpPlanCorrectionTools.cs", "McpQueryTools.cs", "McpSessionTools.cs", "McpWaitTools.cs", "McpWhoDroveItTools.cs"],
            "the #2364 / #2353 WINDOW floor (#3653 item 17): the tier that answered did not hold the whole requested window, so the served series begins later than asked — beside effective_start / effective_hours_back, observed off the served head against the shared ninety-minute TruncationSlack, no cap involved; get_query_trend and get_query_store_top write it in their initializers, the duration-trend trio through TrendDisclosure.WriteTo (Darling) and WriteDisclosure (Lite); get_store_query_history (#5097) writes it beside hours_back from the history's own first capture, not a collector probe; get_query_store_clutter (#3797) writes it in its initializer for its plan-churn and wait arms, which read the same raw tier get_query_store_top does, off the same window-floor read and the same ninety-minute slack; Lite's get_active_queries and get_waiting_tasks (QuerySnapshots / WaitingTasks, read by coverage), get_query_store_regressions (checked against the baseline's start, the earlier of its two windows) and get_query_heatmap (#4966) write it in their initializers through McpQueryTools.WindowNotice, beside a page cut of their own (truncated), so they publish effective_start without effective_hours_back, which the window-floor rule below holds apart for the window floor; Darling's get_server_config_changes, get_database_config_changes and get_trace_flag_changes (#4966) write them after hours_back from the coverage probe of server_config, database_config and trace_flags (the same rule as the viewer's and the web's Config Changes notes), and on their empty answer inside the hints; Darling's get_collection_log (one server), get_plan_corrections and get_memory_pressure_events (#4966) write them after hours_back too: the log from its own coverage probe, which ignores the collector, status and duration filters so the note says where the log starts, plan corrections from plan_correction's coverage, where an answer of only automatic-tuning rows is a data answer, and memory pressure from the events' sample_time with its edge at the purge cutoff, each on its empty answer inside the hints; Darling's get_active_queries, get_waiting_tasks, get_query_heatmap and get_query_store_regressions (#4966) write the same three keys after hours_back through DarlingMcpWindowNotice, with the same wording and the same absence of effective_hours_back (the regressions tool checks its baseline's start, as Lite's does); Darling's get_active_queries (DarlingMcpSessionTools.cs) writes them only when the window was cut, so a covered default call stays inside the response budget and a missing key there means covered (Lite's writes them always), and each of the four leaves them off when its coverage probe failed, since a failed probe costs the notice and never the rows; Darling's get_wait_stats, get_latch_stats and get_spinlock_stats (#4966) write it on a data answer only, and Lite's config-change, collection-log, plan-correction and memory-pressure tools write it as well; and Darling's six PostgreSQL reads get_pg_wait_stats, get_pg_wait_sampling, get_pg_kernel_stats, get_pg_lock_stats, get_pg_predicate_stats and get_pg_server_config_changes (#4966): the coverage of the web's probe source for each read did not reach the start of the requested window; and Darling's five PostgreSQL window reads get_pg_top_queries, get_pg_database_stats, get_pg_io_stats, get_pg_plans and get_pg_cpu_utilization (#4966): the store's coverage did not reach the start of the requested window; and Darling's get_pg_blocking, get_pg_session_states, get_pg_replication_stats and get_pg_xmin_horizon (#4966), the same floor read from the collector's logged runs (the xmin horizon from its table's schedule edge), because a row is stored only while a chain, a held transaction, a replica or a holder exists; Darling's nine get_health_parser_* tools and get_default_trace_events (#4966) write the same three keys after hours_back through DarlingMcpWindowNotice, always on a data answer, and leave them off when their coverage probe failed; so do Lite's get_default_trace_events, get_wait_stats and get_blocking_stats (#4966), the last one once for its two series, from the earlier of the blocked-process and deadlock coverages; Darling's get_blocking, get_deadlocks, get_deadlock_detail, get_blocked_process_xml and get_long_query_completions (#4966) write the three keys after hours_back through DarlingMcpWindowNotice.ReadEventAsync, beside a page cut of their own (truncated), and leave them off when the coverage probe failed; Darling's get_blocking_stats (#4966) writes them after hours_back as one notice for its two series (blocking and deadlock severity), at the later of the two series' floors (blocking: the earlier of blocked_process_reports and dmv_blocking_snapshots), and leaves them off when the probe failed"),
        ("cycles_truncated", ["DarlingMcpPgBlockingTools.cs"],
            "#7455: get_pg_blocking's lock cycles[] share the tool's limit with the chain page and are fetched limit + 1, so the cycle list says on its own whether the window held more cycles than it shows, beside the chain page's truncated — two bounds in one payload, the second spelled <bound>_truncated"),
        ("restarts_truncated", ["DarlingMcpPgServerStateTools.cs"],
            "#12098: get_pg_write_stats lists at most MaxRestartsListed (20) restarts and promotions together, newest first, fetched one past the cap and cut through McpHelpers.BoundPage, beside restarts_returned, so a crash loop does not read as the 20 listed"),
        ("has_more", ["DarlingMcpSchemaTools.cs", "DarlingMcpStoreTableHealthTools.cs"],
            "#7643: the offset-paged schema reads (get_schema_changes and find_schema_objects) say whether another page follows, observed off a limit + 1 fetch (or the response-budget cut), beside next_offset and the page's own truncated, the paging flag get_forced_plans and get_query_store_hints already publish — a caller pages on has_more and next_offset. #8787: get_store_table_health, the same way, over its tables, indexes and partition index coverage sections"),
        ("budget_truncated", ["DarlingMcpAlertTools.cs", "DarlingMcpBlockingTools.cs", "DarlingMcpChangeWatchTools.cs", "DarlingMcpCollectorReadinessTools.cs", "DarlingMcpFleetTools.cs", "DarlingMcpForcedPlanTools.cs", "DarlingMcpHealthTools.cs", "DarlingMcpLongQueryTools.cs", "DarlingMcpObjectStatsTools.cs", "DarlingMcpPgLogEventTools.cs", "DarlingMcpPgServerStateTools.cs", "DarlingMcpPgSessionStatesTools.cs", "DarlingMcpPlanCorrectionTools.cs", "DarlingMcpPvsTools.cs", "DarlingMcpServiceStartTools.cs", "DarlingMcpStoreConnectionsTools.cs", "DarlingMcpStoreJobRunsTools.cs", "DarlingMcpStoreLogTools.cs", "DarlingMcpStoreMetricsTools.cs", "DarlingMcpStorePassStepsTools.cs", "DarlingMcpStoreQueryHistoryTools.cs", "DarlingMcpStoreTableHealthTools.cs", "DarlingMcpTools.cs", "McpAlertTools.cs", "McpAnalysisTools.cs", "McpBlockingTools.cs", "McpHealthTools.cs", "McpLongQueryTools.cs", "McpObjectStatsTools.cs", "McpPlanCorrectionTools.cs", "McpPvsTools.cs", "McpSlowCallTools.cs"],
            "#8568: the 32,768-byte response budget ended the page before the row limit did, whole rows only, observed off the serialized answer (McpResponseBudget.FitPrefix); truncated beside it is true for either bound, and budget_note says how many rows of how many fit and how to read the rest. #8655: get_table_index_sizes' 100-table page on both SKUs, the same way. #8787: get_store_table_health's page, the same number of rows from each section. #8901: get_change_watches keeps whole watches newest first, and one watch over the budget keeps its newest changes (changes_left_out). get_blocking, get_deadlocks, get_long_query_completions and get_plan_corrections keep the leading whole events that fit, with every count and time bound describing the kept events, and the same note; Lite's get_blocked_process_reports, get_deadlocks, get_long_query_completions and get_plan_corrections the same way. #9415: get_service_starts keeps the newest whole starts that fit. #10085: get_store_connections keeps the newest whole minutes that fit, and its truncated stays the row limit's alone. #10097: get_pvs_stats' trend on both SKUs keeps the newest collection times that fit for every database at once, each database's points oldest first, and says so in the same two keys; Darling's get_store_query_history keeps the newest hours of a statement's series, or the heaviest statements of a ranking, the same way. #10086: get_store_metrics leaves whole rows off the row sections of its summary from the end of a fixed section order, and budget_note names each section cut and the narrower call that returns it"),
        ("log_lines_truncated", ["DarlingMcpServiceStartTools.cs"],
            "#9415: get_service_starts lists at most 5 kept ERROR and WARN lines of 160 characters per start, and each start says on its own row when a line was dropped or cut, beside the page's truncated: two bounds in one payload, the second spelled <bound>_truncated"),
        ("rungs_truncated", ["DarlingMcpServiceStartTools.cs"],
            "#9415: get_service_starts lists at most 10 migration rungs per start and cuts each rung's error text at 160 characters, and each start says on its own row when a rung was left out or its text cut (rungs_total and rungs_omitted give the count), beside the page's truncated: two bounds in one payload, the second spelled <bound>_truncated"),
        ("objects_truncated", ["DarlingMcpServiceStartTools.cs"],
            "#9438: get_service_starts with rung lists at most 40 objects per start, and each start says on its own row when objects were left out (objects_total and objects_omitted give the count), beside the page's truncated: two bounds in one payload, the second spelled <bound>_truncated"),
        ("findings_truncated", ["DarlingMcpTools.cs", "McpAnalysisTools.cs"],
            "#4198: get_analysis_findings' GROUP PAGE cut — limit caps the collapsed per-chain groups returned (default 18), independent of the pre-existing truncated above (the raw WindowCoveringLimit occurrence read, beside truncation_note): truncated warns occurrence stats may under-report, findings_truncated warns other diagnostic chains exist but are not on this page at all"),
    ];

    public static readonly (string Key, string[] Files, string WhatItExplains)[] CutNoteKeys =
    [
        ("truncation_note", ["DarlingMcpAgentAlertTools.cs", "DarlingMcpAlertTools.cs", "DarlingMcpBlockingTools.cs", "DarlingMcpClientTimeoutTools.cs", "DarlingMcpConfigHistoryTools.cs", "DarlingMcpCustomAlertTools.cs", "DarlingMcpDataTools.cs", "DarlingMcpDefaultTraceTools.cs", "DarlingMcpFinOpsTools.ApplicationConnections.cs", "DarlingMcpFinOpsTools.DatabaseResources.cs", "DarlingMcpFinOpsTools.HighImpact.cs", "DarlingMcpFinOpsTools.Optimization.cs", "DarlingMcpFleetTools.cs", "DarlingMcpHealthParserTools.cs", "DarlingMcpIdentityCapacityTools.cs", "DarlingMcpJobTools.cs", "DarlingMcpLatchSpinlockTools.cs", "DarlingMcpLongQueryTools.cs", "DarlingMcpMemoryGrantTools.cs", "DarlingMcpPgAutovacuumTools.cs", "DarlingMcpPgBlockingTools.cs", "DarlingMcpPgCpuUtilizationTools.cs", "DarlingMcpPgCronTools.cs", "DarlingMcpPgDatabaseTools.cs", "DarlingMcpPgDeadlockTools.cs", "DarlingMcpPgAutovacuumWorkersTools.cs", "DarlingMcpPgDiskUsageTools.cs", "DarlingMcpPgIndexCandidateTools.cs", "DarlingMcpPgIndexGapsTools.cs", "DarlingMcpPgHostStatsTools.cs", "DarlingMcpPgIndexUsageTools.cs", "DarlingMcpPgInstanceEventsTools.cs", "DarlingMcpPgIoTools.cs", "DarlingMcpPgKernelStatsTools.cs", "DarlingMcpPgLogEventTools.cs", "DarlingMcpPgPlanTools.cs", "DarlingMcpPgPredicateTools.cs", "DarlingMcpPgReplicationStatsTools.cs", "DarlingMcpPgSequenceCapacityTools.cs", "DarlingMcpPgServerStateTools.cs", "DarlingMcpPgSessionStatesTools.cs", "DarlingMcpPgSlotTools.cs", "DarlingMcpPgStandbyStatsTools.cs", "DarlingMcpPgStatementTools.cs", "DarlingMcpPgSubscriptionTools.cs", "DarlingMcpPgTableBloatTools.cs", "DarlingMcpPgWaitSamplingTools.cs", "DarlingMcpPgWaitTools.cs", "DarlingMcpPgWraparoundTablesTools.cs", "DarlingMcpPgWraparoundTools.cs", "DarlingMcpPgXminTools.cs", "DarlingMcpPlanCorrectionTools.cs", "DarlingMcpQueryHeatmapTools.cs", "DarlingMcpQueryStoreAbortsTools.cs", "DarlingMcpQueryStoreClutterTools.cs", "DarlingMcpQueryStoreHistoryTools.cs", "DarlingMcpQueryStoreRegressionTools.cs", "DarlingMcpQueryTagRollupTools.cs", "DarlingMcpSchemaTools.cs", "DarlingMcpServerTrendTools.cs", "DarlingMcpSessionTools.cs", "DarlingMcpStoreQueryHistoryTools.cs", "DarlingMcpTools.cs", "DarlingMcpWhoDroveItTools.cs", "DarlingMcpWindowNotice.cs", "McpAnalysisTools.cs", "McpBlockingTools.cs", "McpClientTimeoutTools.cs", "McpConfigHistoryTools.cs", "McpDefaultTraceTools.cs", "McpHealthParserTools.cs", "McpHealthTools.cs", "McpLongQueryTools.cs", "McpMemoryTools.cs", "McpPlanCorrectionTools.cs", "McpQueryTools.cs", "McpSessionTools.cs", "McpWaitTools.cs", "McpWhoDroveItTools.cs"],
            "the prose beside the flag: on get_analysis_findings (both SKUs) beside truncated, the WindowCoveringLimit read cap observed off a cap + 1 fetch; on get_query_store_top and get_query_store_clutter beside window_truncated, the #2364 window floor — the store's raw retention did not reach the whole requested window (on the clutter view, for the two arms that read the raw tier); on Lite's get_top_queries_by_cpu / get_top_procedures_by_cpu / get_query_store_top (#4231), the same window-floor note, from LocalDataService.GetQueryWindowFloorAsync; and on Lite's get_active_queries, get_waiting_tasks, get_query_store_regressions and get_query_heatmap (#4966), the same note beside window_truncated, built by McpQueryTools.WindowNotice with the table each one read; and on Darling's get_active_queries, get_waiting_tasks, get_query_heatmap and get_query_store_regressions (#4966), the same note beside window_truncated, built by DarlingMcpWindowNotice with the table each one read (query_snapshots, waiting_tasks, query_stats, query_store_stats); Darling's wait, latch and spinlock aggregates (#4966), and Lite's config-change, collection-log, plan-correction and memory-pressure tools, the same note from the coverage probe; and on Darling's six PostgreSQL wait, kernel, lock, predicate and config-change reads (#4966), the same note on the web's probe source for each read; and Darling's get_pg_top_queries, get_pg_database_stats, get_pg_io_stats, get_pg_plans and get_pg_cpu_utilization (#4966), the same note beside window_truncated, built by DarlingMcpWindowNotice over the table each one read, and carried under hints on an empty answer; and Darling's get_pg_blocking, get_pg_session_states, get_pg_replication_stats and get_pg_xmin_horizon (#4966), the same note and hints; and on Darling's nine get_health_parser_* tools and get_default_trace_events (#4966), the same note built by DarlingMcpWindowNotice with the table each one read (system_health_events, default_trace_events); and Lite's get_default_trace_events, get_wait_stats and get_blocking_stats (#4966), the same note over default_trace_events, wait_stats, and blocked_process_report and deadlocks; and Lite's nine get_health_parser_* tools (#4966), the same note over system_health_events; and Darling's get_blocking, get_deadlocks, get_deadlock_detail, get_blocked_process_xml and get_long_query_completions (#4966), the same note, built by DarlingMcpWindowNotice with the collector table each one read; and Darling's get_pg_index_usage (from coverage of pg_index_usage_stats) and get_pg_write_stats (derived from the one row's own first sample, with no probe on a data answer; its empty answer probes pg_write_stats) (#4966), the same note; and on Darling's get_pg_deadlocks and get_pg_log_events (#4966), the same note beside window_truncated on a sparse newest-first event list, from the earlier of the coverage floor and the oldest event shown, whether or not the cap cut the page (the answer reports the cap through truncated)"),
        ("findings_truncated_note", ["DarlingMcpTools.cs", "McpAnalysisTools.cs"],
            "#4198: the prose beside findings_truncated — how many diagnostic chains were active in the window and that raising limit or narrowing hours_back would show more of them"),
    ];


    public static readonly (string Key, string[] Files, string WhatWasCut)[] SourceSideCutKeys =
    [
        ("arguments_truncated", ["DarlingMcpSlowReadTools.cs"],
            "get_slow_reads' arguments: the writer held the recorded arguments to 4,096 bytes and stored a truncated object naming the keys instead, a cut made when the row was written"),
        ("statements_truncated", ["DarlingMcpSlowReadTools.cs"],
            "get_slow_reads' statements: the writer stored at most 50 of the statements a read ran, a cut made when the row was written; statement_count is the whole number"),
        ("capture_was_truncated", ["DarlingMcpPgSessionStatesTools.cs"],
            "the pg_session_states collector's per-capture row cap bit at COLLECTION: the stored rows for that capture are a worst-first sample of the instance's sessions"),
        ("chain_may_be_truncated", ["DarlingMcpPgBlockingTools.cs"],
            "the pg_blocking collector's chain-walk depth cap at COLLECTION: the blocking chain may continue past the last edge stored"),
        ("chain_truncation_note", ["DarlingMcpPgBlockingTools.cs"],
            "the prose beside chain_may_be_truncated — what the depth cap is and why the root shown may not be the root"),
        ("query_text_may_be_truncated", ["DarlingMcpPgBlockingTools.cs"],
            "the statement text cut at COLLECTION to the collector's per-row text cap (track_activity_query_size on the target is the other cutter) — the store never held the rest"),
    ];

    public static readonly (string Key, string[] Files, string WhatWasCut)[] FieldPreviewCutKeys =
    [
        ("script_truncated", ["DarlingMcpFinOpsTools.IndexAnalysis.cs"],
            "get_finops index_analysis' recommendation script — reconstructed T-SQL that can run long — previews to IndexAnalysisTextCap (300) characters by default; full_text returns it whole"),
        ("definition_truncated", ["DarlingMcpFinOpsTools.IndexAnalysis.cs"],
            "get_finops index_analysis' original_index_definition — the reconstructed CREATE statement — previews to IndexAnalysisTextCap (300) characters by default; full_text returns it whole"),
        ("confidence_basis_truncated", ["DarlingMcpTools.cs", "McpAnalysisTools.cs"],
            "#4198: get_analysis_findings' confidence_basis — a near-fixed methodology sentence repeated on every finding (StoryConfidence.DescribeBasis) — previews to 160 characters (FindingTextPreviewLength) by default; full_text returns it whole"),
        ("advice_truncated", ["DarlingMcpTools.cs", "McpAnalysisTools.cs"],
            "#4198: get_analysis_findings' advice.investigation / advice.remediation — free prose repeated on every finding — preview to 160 characters by default; full_text returns both whole. remediation_command is never previewed at any setting, so it carries no *_truncated key of its own"),
        ("deadlock_graph_xml_truncated", ["DarlingMcpBlockingTools.cs", "McpBlockingTools.cs"],
            "#4198: get_deadlock_detail's own wide field — deadlock_graph_xml is a 2000-character preview by default (a busy production store measured 120,454 bytes for 3 graphs), full_graph or a dedup_key call gets the whole XML"),
        ("query_text_truncated", ["DarlingMcpDataTools.cs", "DarlingMcpForcedPlanTools.cs", "DarlingMcpPgKernelStatsTools.cs", "DarlingMcpPgPlanTools.cs", "DarlingMcpPgPredicateTools.cs", "DarlingMcpPgStatementTools.cs", "DarlingMcpPgWaitSamplingTools.cs", "DarlingMcpPlanCorrectionTools.cs", "DarlingMcpQueryStoreAbortsTools.cs", "DarlingMcpQueryStoreRegressionTools.cs", "DarlingMcpSessionTools.cs", "DarlingMcpWhoDroveItTools.cs", "McpPlanCorrectionTools.cs", "McpQueryTools.cs", "McpSessionTools.cs", "McpWhoDroveItTools.cs"],
            "#4198: query_text is previewed at read time by four tools: get_active_queries at 300 chars (500 until #4966's window-floor keys, 400 until #10350's tempdb/log columns needed the room; full_text gets the whole text; a synthetic 50-row page measured 81,489 bytes), get_query_store_regressions at 240 chars (full_text opts back in; a busy production store measured 211 KB at default arguments), get_plan_corrections at 150 chars (full_text gets the whole text; the full text IS in the store, not collector-capped), get_query_store_top at 400 chars (full_text gets the whole text; query_store_stats.query_text is not collector-capped either). get_query_store_top's MCP signature forwards to an internal previewLength overload so the web viewer can keep the OLD 2000-char cap that field already had, rather than switching to full text the way get_deadlock_detail's never-capped field does. get_pg_top_queries (#6131) previews at 400 chars too, full_text opts back in; it measured 59.6 KB at default arguments with every statement whole. get_pg_wait_sampling and get_pg_kernel_stats (#7428) return the same 400-char preview of the statement behind each queryid, full_text opts back in. get_query_store_hints (#6581) shows the stored text of each hinted query cut to 1000 chars with query_text_truncated per row (the hint is the point of that read, the text only says which query it is; a bounded page of at most 200 hints, so the cut is a size bound, not a preview)"),
        ("error_message_truncated", ["DarlingMcpDataTools.cs", "McpHealthTools.cs"],
            "#4198: get_collection_log's own wide field — error_message is a 500-character preview by default (a seeded store measured 90,514 bytes for 200 rows at the old 200-row default), full_text opts back into the whole (up to 4000-character, DarlingObservability.LogCollectionAsync's own write-time ceiling) field"),
        ("run_note_truncated", ["DarlingMcpDataTools.cs", "McpHealthTools.cs"],
            "#7416: get_collection_log's run_note — what a SUCCESS run left in the stored message column (error_message holds only the error of a run that did not succeed) — previews to the same 500 characters as error_message; full_text returns it whole"),
        ("view_definition_truncated", ["DarlingMcpSchemaTools.cs"],
            "#7643: get_object_definition's view_definition — a stored view's text, which can run to megabytes — is cut on a text element to MaxViewDefinitionJsonBytes (8 KB of serialized JSON) with view_definition_length beside it; a size bound under the 32 KB response budget, not a preview with an opt-in"),
        ("last_error_truncated", ["DarlingMcpDataTools.cs", "McpHealthTools.cs"],
            "#4198: get_collection_health's PartialCollectionHealthRow.last_error preview, the row that fails IsCollectionHealthCompactEligible — the same ErrorMessagePreviewLength (500 chars) get_collection_log's error_message_truncated previews to, so a caller never learns two truncation lengths for what is fundamentally the same raw error text; full_detail=true opts back into the whole field"),
        ("output_finding_truncated", ["DarlingMcpDataTools.cs", "McpHealthTools.cs"],
            "#4198: get_collection_health's PartialCollectionHealthRow.output_finding — a template sentence (FormatOutputFinding), not raw free text, and measured as the single dominant cost on a fixture where every row needs a look — previews to OutputFindingPreviewLength (200 chars) by default; full_detail=true opts back into the whole field"),
        ("blocked_sql_text_truncated", ["DarlingMcpBlockingTools.cs", "McpBlockingTools.cs"],
            "#4198: get_blocking/get_blocked_process_reports' blocked_sql_text previewed to SqlTextPreviewLength (150 chars) — the default row LIMIT also halved (30 -> 15), because the row's other ~37 fields, not this column alone, were most of the default page's weight; full_text or a dedup_key call (Darling only) gets the whole text"),
        ("blocking_sql_text_truncated", ["DarlingMcpBlockingTools.cs", "McpBlockingTools.cs"],
            "#4198: get_blocking/get_blocked_process_reports' blocking_sql_text, previewed the same way as blocked_sql_text_truncated"),
        ("last_query_text_truncated", ["DarlingMcpPgSessionStatesTools.cs"],
            "#7428: get_pg_session_states' last_query_text is the statement text behind last_query_id, a 400-character preview by default (the same rules as get_pg_top_queries) with full_text: true returning it whole"),
        ("detail_text_truncated", ["DarlingMcpAlertTools.cs", "McpAlertTools.cs"],
            "#8568: get_alert_history's detail_text is a 400-character preview by default (DetailTextPreviewLength on both SKUs) with detail_text_length beside it; full_text returns it whole"),
        ("top_query_text_truncated", ["DarlingMcpQueryHeatmapTools.cs", "McpQueryTools.cs"],
            "get_query_heatmap's (#4198) per-cell top-query preview width (DefaultPreviewLength on both SKUs) — the full statement is already in the store; full_text opts back into it rather than re-paging, so this is not the page dialect's truncated and nothing was lost the way a source-side cut loses it"),
    ];

    public static readonly (string Key, string[] Files, string WhatIsWithheld)[] WithheldSummaryKeys =
    [
        ("answered_rows_withheld", ["DarlingMcpPgIndexTools.cs"], "#3594's reach verdict: the answered-index summary is withheld rather than published as a count of the page"),
        ("created_rows_withheld", ["DarlingMcpPgServerStateTools.cs"], "#3594's reach verdict: the created-slot summary is withheld rather than published as a count of the page"),
    ];

    public static readonly (string Key, string[] Files, string WhyItSurvives)[] PageCountsUnderANeutralNoun =
    [
        ("shown", ["DarlingMcpDefaultTraceTools.cs", "DarlingMcpHealthParserTools.cs", "DarlingMcpJobTools.cs", "DarlingMcpTools.cs", "McpAnalysisTools.cs", "McpDefaultTraceTools.cs", "McpHealthParserTools.cs"],
            "the page's count beside an honest WHOLE total (total_entries / total_events / total_facts, or a <noun>_count over the whole in-memory set) — the cut is exact and disclosed by the pair; the #3594 spelling is *_returned + truncated, and the rename is fenced tonight because four PgTarget* test files read shown off get_analysis_facts"),
    ];


    public static readonly (string Key, string[] Files, string WhatItActuallyIs)[] CutHomonyms =
    [
        ("is_partial", ["DarlingMcpPgIndexUsageTools.cs"], "a PARTIAL INDEX (CREATE INDEX … WHERE) — an index property the collector reads off pg_index, not a cut"),
        ("log_truncation_holdup_reason", ["DarlingDataReader.cs", "DarlingDataReader.HostMetrics.cs", "DarlingHotspotReader.cs"], "#8881: the SQL Server transaction-log truncation holdup reason read off sys.dm_db_log_stats (why the tempdb log cannot clear), a tempdb column name, not a cut"),
        ("partial_count", ["DarlingMcpPgLoggingAuditTools.cs"], "the number of logging-audit facets whose verdict is `partial` (DarlingPgLoggingAudit.Partial) — a verdict tally, not a cut"),
        ("window_truncated_servers", ["DarlingMcpFleetTools.cs"], "#7010: get_fleet_overview's sorted names (at most 20) of the cards whose own window_truncated is true — a roster of which servers were cut, not a cut flag; the flag keeps its window_truncated spelling on each card and at the top level"),
        ("window_truncated_servers_more", ["DarlingMcpFleetTools.cs"], "#7010: the count of window-truncated servers beyond the 20 named in window_truncated_servers, written only when there are more — a tally of the roster's overflow, not a cut flag"),
        ("partial", ["DarlingMcpStoreJobRunsTools.cs", "DarlingMcpStoreMetricsTools.cs", "DarlingMcpTrendTools.cs", "McpQueryTools.cs"], "get_store_metrics' store.daily_growth point (#4734): true for the UTC day still in progress, whose delta runs from the previous day's last snapshot to the latest one so far and is not a full day's growth; and (#8575) a get_query_store_duration_trend point whose Query Store interval was still open when last captured, rated over covered_seconds and not its whole length: whether the period is over, not a page or window cut"),
    ];

    /// <summary>The spellings this lane retired, named so their return fails as THE regression rather than as
    /// an unclassified key: both were <c>x.Count &gt;= cap</c> inferences, and the fix is <c>cap + 1</c> +
    /// <c>McpHelpers.BoundPage</c> + <c>truncated</c>.</summary>
    public static readonly string[] RetiredCutSpellings = ["limit_reached", "history_capped"];

    /// <summary>The innermost <c>{ … }</c> around <paramref name="at"/> in strings-blanked code: back to the
    /// first unmatched opener, forward to its match.</summary>
    private static (int Open, int Close) EnclosingBlock(string code, int at)
    {
        var depth = 0;
        var open = -1;
        for (var i = at; i >= 0; i--)
        {
            if (code[i] == '}')
            {
                depth++;
            }
            else if (code[i] == '{')
            {
                if (depth == 0)
                {
                    open = i;
                    break;
                }

                depth--;
            }
        }

        Assert.True(open >= 0, $"no block encloses offset {at}");

        depth = 0;
        for (var i = open; i < code.Length; i++)
        {
            if (code[i] == '{')
            {
                depth++;
            }
            else if (code[i] == '}' && --depth == 0)
            {
                return (open, i);
            }
        }

        Assert.Fail($"the block opened at offset {open} never closes");
        return default;
    }

    /* ───────────────────────── rule: one vocabulary — severity words ───────────────────────── */

    /// <summary>
    /// <b>The band canon.</b> One spelling for a health band on the wire: the PascalCase enum token —
    /// <c>Healthy</c> / <c>Warning</c> / <c>Critical</c> / <c>Unknown</c> (<c>HealthSeverity</c>,
    /// <c>AgTopology.SeverityLabel</c>, <c>ServerHealthClassifier.BandLabel</c>) and <c>NoData</c> for the daily
    /// band's no-verdict (<c>DailyHealthBand</c>). It is the spelling the web client keys its CSS classes on
    /// (<c>band-Warning</c>, <c>sev-Critical</c>). These are the files that write a band out as a string literal;
    /// every other band reaches the wire through an enum's <c>ToString()</c> and cannot drift by spelling.
    /// </summary>
    public static readonly (string Spelling, string[] Files)[] BandCanonSpellings =
    [
        ("Critical", ["DarlingAgReader.cs", "DarlingMcpPgIndexUsageTools.cs", "DarlingMcpPgSessionStatesTools.cs", "DarlingMcpPgTableBloatTools.cs"]),
        ("Healthy", ["DarlingAgReader.cs", "DarlingMcpPgIndexUsageTools.cs", "DarlingMcpPgSessionStatesTools.cs", "DarlingMcpPgTableBloatTools.cs"]),
        ("Unknown", ["DarlingAgReader.cs", "DarlingMcpPgSessionStatesTools.cs", "DarlingMcpPgTableBloatTools.cs"]),
        ("Warning", ["DarlingAgReader.cs", "DarlingMcpPgIndexUsageTools.cs", "DarlingMcpPgSessionStatesTools.cs", "DarlingMcpPgTableBloatTools.cs"]),
    ];

    /// <summary>
    /// <b>Every other literal that spells a severity word</b> under either SKU's Mcp directory, with what it
    /// actually is. #3699 counted eight spellings of four words; read from the source, six of the eight are
    /// not bands at all — they are other vocabularies that happen to use the same word, or the word on the way
    /// IN — and moving them to the canon would either break a scale whose other rungs are not severity words or
    /// rewrite what a DMV says. Each is rostered by (spelling, file) with the vocabulary it belongs to, so a
    /// NEW lower- or upper-case severity literal in any other file fails as a band spelled wrong, and a rostered
    /// one that disappears fails until the roster follows it.
    ///
    /// <para>The one of these that is a severity by any reading — the PostgreSQL tools' severity-TOKEN ladder,
    /// <c>ok / info_* / warning[_*] / critical_*</c> (autovacuum, replication slots, wraparound; the web client
    /// renders the token untranslated by design, <c>server-tabs.js</c>) — is a different vocabulary from the
    /// band, not a case variant of it: the tier is a prefix and the REASON is the rest of the token. Collapsing
    /// it into the canon means splitting <c>severity</c> into a band plus a <c>reason</c> on three tools, which
    /// is a payload reshape and a maintainer's call, not a spelling. The bare <c>warning</c> on the wraparound
    /// ladder is that family's tier with no qualifier, and <see cref="TheLadderTier_IsAPrefixOfATokenFamily_NotABand"/>
    /// executes the ladder around it.</para>
    /// </summary>
    public static readonly (string Spelling, string File, string WhatItIs)[] SeverityHomonyms =
    [
        ("HEALTHY", "DarlingAgReader.cs",
            "SQL Server's own synchronization_health_desc token, PARSED on the way in and banded to HealthSeverity — input vocabulary, never emitted"),
        ("HEALTHY", "DarlingFleetReader.cs",
            "the collector-health row status (the shared NEVER_RUN / NO_PERMISSIONS / FAILING / STALE / WARNING / HEALTHY vocabulary), compared on the way in to count a server's healthy collectors — input vocabulary"),
        ("HEALTHY", "DarlingGatedCollectorRows.cs",
            "the collector-health row status (the same shared vocabulary as DarlingFleetReader's), compared on the way in to tell a HEALTHY Always On collector (shown as not applicable on a server without Always On) from a failing one that keeps its log row — input vocabulary, never emitted"),
        ("Unknown", "DarlingMcpTools.cs",
            "audit_config's edition-NAME fallback (Enterprise / Standard / … / Unknown) — a name, spelled as the canon by coincidence"),
        ("Unknown", "McpAnalysisTools.cs",
            "audit_config's edition-NAME fallback — the Lite twin of the above"),
        ("unknown", "DarlingMcpPlanForcePrecheckTools.cs",
            "get_plan_force_precheck's unknown[] section name: the checks the store could not answer, listed beside warnings and blockers and never either (#5632). A section name, not a band"),
        ("unknown", "DarlingMcpTools.cs",
            "mute_analysis_finding's kind (plain / read-only / per-database) for a resolved server that has no definition row in the store (one defined in darling.json) — a registration kind, not a band"),
        ("unknown", "DarlingMcpPgWaitSamplingTools.cs",
            "the wait-instrument token for an arm this build does not know (PgWaitInstrument's service_sampled / pg_wait_sampling / … vocabulary) — an instrument, not a band"),
        ("unknown", "DarlingPgLoggingAudit.cs",
            "the logging audit's verdict vocabulary (instrumented / partial / off / unknown) — a verdict, not a band"),
        ("unknown", "McpHealthTools.cs",
            "get_collection_health's version-string fallback when the assembly carries no version — a version, not a band"),
        ("warning", "DarlingMcpPgWraparoundTools.cs",
            "the bare tier of the PostgreSQL severity-TOKEN ladder (ok / info_anti_wraparound_vacuum_expected / warning / critical_failsafe_range / critical_wraparound_imminent) — a tier-prefixed token family, not a case variant of the band"),
        ("warning", "DarlingMcpTools.cs",
            "audit_config's per-recommendation status (ok / warning / review, plus not_applicable since #3691 line 70 for a PostgreSQL knob the engine does not consult — Aurora's checkpoint_timeout and max_wal_size) — the lower-case status vocabulary every `status` key on the surface speaks, not a band"),
        ("warning", "McpAnalysisTools.cs",
            "audit_config's per-recommendation status — the Lite twin of the above"),
    ];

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
