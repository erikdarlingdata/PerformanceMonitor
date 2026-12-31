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
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The web alert rule editor's reading of a saved scope (#8077), run in Node: a scope with a servers list and no mode loads as the
/// servers mode and saves it back, a tagId with no mode loads as the tag mode, and the two shapes the editor cannot read without
/// guessing (both keys, or an explicit mode beside another mode's key) are left as they are for the validator to refuse. Behaviour
/// only; the spelling of the editor's source is not pinned.
/// </summary>
public sealed class AlertEditorScopeBehaviourTests
{
    private static readonly Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "alert-editor-scope-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped editor script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the alert editor scope harness did not finish in 30 s");
            }

            Assert.True(proc.ExitCode == 0, "the alert editor scope harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static string[] Strings(JsonElement e) => e.EnumerateArray().Select(x => x.GetString()!).ToArray();

    [Theory]
    [InlineData("breach", "Samples to fire must be at least 1.")]
    [InlineData("clear", "Samples to resolve must be at least 1.")]
    [InlineData("interval", "The evaluation interval must be at least 30 seconds.")]
    public void TextThatIsNotAWholeNumberInRange_BlocksTheSaveAndThePreview(string box, string message)
    {
        // #12950: the typed text is refused, not replaced by another number. A box the browser cannot read is not blank.
        foreach (var r in Run().GetProperty(box).EnumerateArray())
        {
            Assert.Equal(message, r.GetProperty("blocker").GetString());
            Assert.False(r.GetProperty("previews").GetBoolean());
        }
    }

    [Fact]
    public void AWholeNumberInRange_AndABlankInterval_AreSaved()
    {
        var good = Run().GetProperty("good");
        Assert.All(good.EnumerateArray(), r => Assert.Equal(JsonValueKind.Null, r.GetProperty("blocker").ValueKind));
        Assert.Equal(3, good[0].GetProperty("hysteresis").GetProperty("breachSamples").GetInt32());
        Assert.Equal(90, good[1].GetProperty("interval").GetInt32());
        Assert.Equal(JsonValueKind.Null, good[2].GetProperty("interval").ValueKind);
    }

    [Fact]
    public void AnUnreadableThresholdBox_BlocksTheSave()
    {
        // #12950: the browser gives "" for text it cannot read, which would save the rule with no critical threshold.
        Assert.Contains("critical threshold", Run().GetProperty("critical").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void AGroupedRule_SavesItsStoredDefinition_UntilASettingChanges()
    {
        var shape = Run();
        Assert.True(JsonElement.DeepEquals(shape.GetProperty("groupedStored"), shape.GetProperty("groupedUnchanged")));

        var changed = shape.GetProperty("groupedChanged");
        Assert.False(changed.GetProperty("metric").TryGetProperty("groupBy", out _));
        Assert.Equal(2000, changed.GetProperty("predicate").GetProperty("warnThreshold").GetInt32());

        // The preview tests the unchanged rule by its id, because a sent definition with a groupBy is refused.
        var preview = shape.GetProperty("groupedPreviewUnchanged");
        Assert.Equal(12, preview.GetProperty("rule_id").GetInt32());
        Assert.False(preview.TryGetProperty("definition", out _));
        Assert.True(shape.GetProperty("groupedPreviewChanged").TryGetProperty("definition", out _));
    }

    [Fact]
    public void AStoredScopeAndOperator_AreReadAsWhatTheyMean_AndNothingUnknownIsReplaced()
    {
        // #13492: a display name one server has becomes its stored name. A shared or unknown name, and an unknown operator, stay.
        Assert.Equal(new[] { "host-a", "host-d", "Twin", "gone" }, Strings(Run().GetProperty("storedNames")));
        Assert.Equal(new[] { "lt", "le", "gt", "ge", "near" }, Strings(Run().GetProperty("operators")));
    }

    [Fact]
    public void AMeasureNoSqlServerPlatformCollects_IsNamedByItsEngine_AndASqlServerOneIsNot()
    {
        // #13761: a PostgreSQL measure listed the four SQL Server platforms it is missing from, on-prem included.
        foreach (var (key, engine) in new[] { ("platformsPostgres", "PostgreSQL"), ("platformsAurora", "Aurora") })
        {
            var shape = Run().GetProperty(key);
            var texts = Strings(shape.GetProperty("titles")).Append(Assert.Single(Strings(shape.GetProperty("badges"))));
            Assert.All(texts, t =>
            {
                Assert.StartsWith(engine, t, StringComparison.Ordinal);
                Assert.DoesNotContain("on-prem", t, StringComparison.Ordinal);
            });
        }

        Assert.Empty(Strings(Run().GetProperty("platformsSqlServer").GetProperty("badges")));
        var partial = Assert.Single(Strings(Run().GetProperty("platformsNoAzureDb").GetProperty("badges")));
        Assert.Contains("Azure SQL DB", partial, StringComparison.Ordinal);
        Assert.DoesNotContain("PostgreSQL", partial, StringComparison.Ordinal);
    }

    [Fact]
    public void ANewRule_StartsWithTheViewersValues_AndAStoredRuleKeepsItsOwn()
    {
        var shape = Run();
        double[] Starts(string key) => shape.GetProperty(key).EnumerateArray().Select(v => v.GetDouble()).ToArray();

        Assert.Equal(new[] { 0.25, 3, 2 }, Starts("startsNew"));
        Assert.Equal(new[] { 0.25, 3, 2 }, Starts("startsSeeded"));
        Assert.Equal(new double[] { 6, 5, 4 }, Starts("startsStored"));
        // A definition that leaves them out runs with the backend's defaults, so the editor shows those.
        Assert.Equal(new double[] { 1, 1, 1 }, Starts("startsStoredBare"));
    }

    [Fact]
    public void AServersListWithNoMode_LoadsAsServers_AndSavesThatMode()
    {
        var shape = Run().GetProperty("serversOnly");
        Assert.Equal("servers", shape.GetProperty("scopeMode").GetString());
        Assert.Equal(new[] { "alpha", "beta" }, Strings(shape.GetProperty("scopeServers")));
        var saved = shape.GetProperty("saved");
        Assert.Equal("servers", saved.GetProperty("mode").GetString());
        Assert.Equal(new[] { "alpha", "beta" }, Strings(saved.GetProperty("servers")));
    }

    [Fact]
    public void ATagIdWithNoMode_LoadsAsTag_AndSavesThatMode()
    {
        var shape = Run().GetProperty("tagOnly");
        Assert.Equal("tag", shape.GetProperty("scopeMode").GetString());
        Assert.Equal(7, shape.GetProperty("scopeTagId").GetInt32());
        var saved = shape.GetProperty("saved");
        Assert.Equal("tag", saved.GetProperty("mode").GetString());
        Assert.Equal(7, saved.GetProperty("tagId").GetInt32());
    }

    [Fact]
    public void BothKeysWithNoMode_IsNotGuessed_TheEditorStaysOnAll()
    {
        // The validator refuses the stored rule and says so; the editor does not pick one of the two keys for the author.
        var shape = Run().GetProperty("both");
        Assert.Equal("all", shape.GetProperty("scopeMode").GetString());
    }

    [Fact]
    public void AnExplicitMode_IsKept_BesideAKeyFromAnotherMode()
    {
        // An explicit mode is the author's statement; the editor shows it and the validator's refusal of the stray key stands.
        var shape = Run().GetProperty("explicitAllWithServers");
        Assert.Equal("all", shape.GetProperty("scopeMode").GetString());
    }
}
