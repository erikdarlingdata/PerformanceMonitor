/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12400: the paste-ready fix for a file on percent autogrowth picks its fixed step from the file's size and type, and the step is never
/// larger than the percent step it replaces. The extractor and the statement renderer are shared by Lite and Darling. #12432: the advice
/// sentence is built from the same tier tables the step comes from.
/// </summary>
public sealed class AutogrowthStepBySizeTests
{
    private static IReadOnlyList<FileGrowthTarget> Extract(params (string Type, double SizeMb, int Pct)[] files)
    {
        var finding = new AnalysisFinding
        {
            RootFactKey = "FILE_AUTOGROWTH_PERCENT",
            DrillDown = new Dictionary<string, object>
            {
                ["autogrowth_percent_files"] = files.Select((f, i) => new
                {
                    database = "Sales",
                    logical_file_name = "file_" + i,
                    file_type = f.Type,
                    total_size_mb = f.SizeMb,
                    growth_pct = f.Pct
                }).ToList()
            }
        };
        return FactRemediation.ExtractFileGrowthTargets(finding);
    }

    [Fact]
    public void ALargeLogOnTenPercent_GetsAStepInTheAdvisedRange_NotSixtyFourMegabytes()
    {
        var targets = Extract(("LOG", 200 * 1024, 10));

        var step = Assert.Single(targets).RecommendedGrowthMb;

        Assert.Equal(4096, step);
        Assert.True(step <= 200 * 1024 * 10 / 100, "the step is larger than the percent step it replaces");
    }

    [Fact]
    public void LogSteps_FollowTheFileSize()
    {
        var targets = Extract(("LOG", 512, 10), ("LOG", 10 * 1024, 10), ("LOG", 30 * 1024, 10), ("LOG", 100 * 1024, 10));

        Assert.Equal([51, 1024, 1024, 4096], targets.Select(t => t.RecommendedGrowthMb));
    }

    [Fact]
    public void DataSteps_FollowTheFileSize()
    {
        var targets = Extract(("ROWS", 512, 50), ("ROWS", 5 * 1024, 50), ("ROWS", 20 * 1024, 50), ("ROWS", 500 * 1024, 10));

        Assert.Equal([64, 256, 1024, 1024], targets.Select(t => t.RecommendedGrowthMb));
    }

    [Fact]
    public void TheStepIsNeverLargerThanThePercentStepItReplaces()
    {
        /* 10 GB at 1 percent grows 102 MB at a time: the data tier would say 256 MB, which is larger. */
        var target = Assert.Single(Extract(("ROWS", 10 * 1024, 1)));

        Assert.Equal(102, target.RecommendedGrowthMb);
        Assert.Equal("ALTER DATABASE [Sales] MODIFY FILE (NAME = [file_0], FILEGROWTH = 102MB);",
            FactRemediation.BuildModifyFileStatement(target.Database, target.LogicalFileName, target.RecommendedGrowthMb));
    }

    [Fact]
    public void TheAdviceNamesTheSameRuleTheStatementUses()
    {
        var fact = new Fact { Key = "FILE_AUTOGROWTH_PERCENT", Value = 2 };
        fact.Metadata["file_count"] = 2;
        fact.Metadata["database_count"] = 1;

        var composed = FactAdvice.Compose("FILE_AUTOGROWTH_PERCENT", new Dictionary<string, Fact> { ["FILE_AUTOGROWTH_PERCENT"] = fact })!;
        var plain = FactAdvice.Compose("FILE_AUTOGROWTH_PERCENT", new Dictionary<string, Fact>())!;

        Assert.Contains(FactRemediation.GrowthStepRule, composed.Remediation);
        Assert.Contains(FactRemediation.GrowthStepRule, plain.Remediation);
    }

    /// <summary>#13898: the verbs follow the number of files.</summary>
    [Theory]
    [InlineData(1, "1 file grows by percentage", "as it grows", " is set to grow")]
    [InlineData(2, "2 files grow by percentage", "as they grow", " are set to grow")]
    public void TheAdviceVerbs_FollowTheFileCount(int files, string headline, string tail, string investigation)
    {
        var fact = new Fact { Key = "FILE_AUTOGROWTH_PERCENT", Value = files };
        fact.Metadata["file_count"] = files;

        var advice = FactAdvice.Compose("FILE_AUTOGROWTH_PERCENT", new Dictionary<string, Fact> { ["FILE_AUTOGROWTH_PERCENT"] = fact })!;

        Assert.StartsWith(headline, advice.Headline);
        Assert.EndsWith(tail, advice.Headline);
        Assert.Contains(investigation, advice.Investigation);
    }

    [Fact]
    public void TheAdviceSentenceIsBuiltFromTheTierTables()
    {
        var rule = FactRemediation.GrowthStepRule;
        var dataStart = rule.IndexOf("Data files:", System.StringComparison.Ordinal);
        Assert.True(dataStart > 0, "the sentence names the data files after the log files");

        AssertTiersInOrder("Log files", rule[..dataStart], FactRemediation.LogGrowthTiers);
        AssertTiersInOrder("Data files", rule[dataStart..], FactRemediation.DataGrowthTiers);
    }

    private static void AssertTiersInOrder(string label, string sentence, (double FromGb, int StepMb)[] tiers)
    {
        var at = 0;
        for (var i = 0; i < tiers.Length; i++)
        {
            var step = tiers[i].StepMb >= 1024 && tiers[i].StepMb % 1024 == 0 ? tiers[i].StepMb / 1024 + " GB" : tiers[i].StepMb + " MB";
            var bound = (i < tiers.Length - 1 ? tiers[i + 1].FromGb : tiers[i].FromGb).ToString("0.##", System.Globalization.CultureInfo.InvariantCulture) + " GB";

            var stepAt = sentence.IndexOf(step, at, System.StringComparison.Ordinal);
            Assert.True(stepAt >= 0, $"{label}: step '{step}' of tier {i} is missing or out of order in: {sentence}");
            var boundAt = sentence.IndexOf(bound, stepAt, System.StringComparison.Ordinal);
            Assert.True(boundAt >= 0, $"{label}: bound '{bound}' of tier {i} is missing or out of order in: {sentence}");
            at = boundAt;
        }
    }
}
