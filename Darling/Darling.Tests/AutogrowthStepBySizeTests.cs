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
/// larger than the percent step it replaces. Before, every log file got 64 MB however large it was (a 200 GB log at 10 percent was set to
/// grow in 3,000 steps) and every data file got 1 GB. The extractor and the statement renderer are shared by Lite and Darling.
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
}
