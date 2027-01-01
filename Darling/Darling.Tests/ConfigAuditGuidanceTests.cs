using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #7400: the config audit suggested a negative max server memory on a server under 4 GB of RAM
/// (<c>total - max(4096, 10%)</c> with no floor). One shared helper now serves the Darling audit, the Lite audit and the max
/// memory fact card, so these tests drive the helper and the card text.
/// </summary>
public sealed class ConfigAuditGuidanceTests
{
    /// <summary>The reserve is the larger of 4,096 MB and 10% of RAM, never more than half of RAM. At 8 GB and above it is the
    /// old reserve; below that it is half of RAM, so the suggestion is positive and under the RAM.</summary>
    [Theory]
    [InlineData(1023, 511.5, 511)]
    [InlineData(2048, 1024, 1024)]
    [InlineData(4096, 2048, 2048)]
    [InlineData(8192, 4096, 4096)]
    [InlineData(65536, 6553.6, 58982)]
    public void OsReserve_AndSuggestion_AreCappedAtHalfOfRam_AndUnchangedFrom8Gb(double totalMb, double expectedReserve, int expectedSuggested)
    {
        Assert.Equal(expectedReserve, ConfigAuditGuidance.OsReserveMb(totalMb), 3);
        Assert.Equal(expectedSuggested, ConfigAuditGuidance.SuggestedMaxMemoryMb(totalMb));
        Assert.True(ConfigAuditGuidance.SuggestedMaxMemoryMb(totalMb) > 0);
    }

    [Fact]
    public void OsReserve_OfUnknownRam_IsZero()
    {
        Assert.Equal(0, ConfigAuditGuidance.OsReserveMb(0));
        Assert.Equal(0, ConfigAuditGuidance.SuggestedMaxMemoryMb(0));
    }

    /// <summary>The audit row for the server in the report: 92,160 MB configured on 1,023 MB of RAM read "reduce to ~-3,073 MB".</summary>
    [Fact]
    public void AuditMaxMemory_WithMaxAboveRamOnA1023MbServer_ReducesToAPositiveFigure()
    {
        var audit = ConfigAuditGuidance.AuditMaxMemory(92160, 1023);

        Assert.Equal("review", audit.Status);
        Assert.Equal(511, audit.Suggested);
        Assert.Contains("Consider reducing to ~511 MB", audit.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("~-", audit.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AuditMaxMemory_AtTheDefaultOnA1023MbServer_StatesTheReserveItUsed()
    {
        var audit = ConfigAuditGuidance.AuditMaxMemory(2147483647, 1023);

        Assert.Equal("warning", audit.Status);
        Assert.Equal(511, audit.Suggested);
        Assert.Contains("~511 MB (leaving 512 MB for the OS)", audit.Message, StringComparison.Ordinal);
    }

    /// <summary>At or under the smaller suggestion there is nothing to reduce: the row is ok and keeps the configured value.</summary>
    [Theory]
    [InlineData(511)]
    [InlineData(400)]
    public void AuditMaxMemory_AtOrUnderTheSuggestionOnA1023MbServer_IsOk(int maxMemory)
    {
        var audit = ConfigAuditGuidance.AuditMaxMemory(maxMemory, 1023);

        Assert.Equal("ok", audit.Status);
        Assert.Equal(maxMemory, audit.Suggested);
        Assert.DoesNotContain("reduc", audit.Message, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>Nothing changes at 8 GB and above: the same suggestion and sentence the audit always gave.</summary>
    [Fact]
    public void AuditMaxMemory_On64GbServer_IsTheOldFigureAndSentence()
    {
        var atDefault = ConfigAuditGuidance.AuditMaxMemory(2147483647, 65536);
        Assert.Equal(58982, atDefault.Suggested);
        Assert.Contains("~58,982 MB (leaving 6,554 MB for the OS)", atDefault.Message, StringComparison.Ordinal);

        var over = ConfigAuditGuidance.AuditMaxMemory(65536, 65536);
        Assert.Equal("review", over.Status);
        Assert.Contains("Consider reducing to ~58,982 MB to leave room for the OS.", over.Message, StringComparison.Ordinal);

        Assert.Equal("ok", ConfigAuditGuidance.AuditMaxMemory(58982, 65536).Status);
    }

    /// <summary>With no RAM collected the text states the rule, which now includes the half-of-RAM cap.</summary>
    [Fact]
    public void AuditMaxMemory_WithNoRamCollected_StatesTheRule()
    {
        var audit = ConfigAuditGuidance.AuditMaxMemory(2147483647, 0);

        Assert.Equal("warning", audit.Status);
        Assert.Contains("the larger of 4 GB and 10% of RAM, but never more than half of RAM", audit.Message, StringComparison.Ordinal);
    }

    /// <summary>The max memory fact card (Darling and Lite share it) states the same figure and the reserve it used.</summary>
    [Fact]
    public void MaxMemoryFactCard_OnA1023MbServer_SuggestsAPositiveCap_AndStatesTheReserve()
    {
        var facts = new Dictionary<string, Fact>
        {
            ["MEMORY_TOTAL_PHYSICAL_MB"] = new() { Source = "memory", Key = "MEMORY_TOTAL_PHYSICAL_MB", Value = 1023 },
            ["CONFIG_MAX_MEMORY_MB"] = new() { Source = "config", Key = "CONFIG_MAX_MEMORY_MB", Value = 2147483647 },
        };

        var advice = FactAdvice.Compose("CONFIG_MAX_MEMORY_MB", facts)!;

        Assert.Contains("~511 MB (1,023 MB total minus 512 MB for the OS)", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("'max server memory (MB)', 511", advice.Remediation, StringComparison.Ordinal);
    }

    /// <summary>#14428: a cap at or above physical RAM scores what the unlimited default scores and roots a finding. A cap under the RAM,
    /// an unknown RAM (0) and an Azure SQL Database, with or without a vCore count, do not.</summary>
    [Theory]
    [InlineData(200_000, 100_000, "box", true)]
    [InlineData(100_000, 100_000, "box", true)]
    [InlineData(96_000, 100_000, "box", false)]
    [InlineData(200_000, 0, "box", false)]
    [InlineData(200_000, 100_000, "azure-vcore", false)]
    [InlineData(200_000, 100_000, "azure-dtu", false)]
    public void MaxMemoryAtOrAboveRam_ScoresAsTheUnlimitedDefault(double cap, double totalMb, string platform, bool flagged)
    {
        var maxMemory = ScoredMaxMemory(cap, totalMb, platform, out var stories);
        var unlimited = ScoredMaxMemory(FactRemediation.UnconfiguredMaxMemoryMb, totalMb, "box", out _);

        Assert.True(unlimited.BaseSeverity > 0);
        Assert.Equal(flagged ? unlimited.BaseSeverity : 0, maxMemory.BaseSeverity);
        Assert.Equal(flagged, stories.Any(s => s.RootFactKey == "CONFIG_MAX_MEMORY_MB"));
    }

    private static Fact ScoredMaxMemory(double cap, double totalMb, string platform, out List<AnalysisStory> stories)
    {
        var maxMemory = new Fact { Source = "config", Key = "CONFIG_MAX_MEMORY_MB", Value = cap };
        var facts = new List<Fact> { maxMemory };
        if (totalMb > 0)
            facts.Add(new() { Source = "memory", Key = "MEMORY_TOTAL_PHYSICAL_MB", Value = totalMb });
        if (platform == "azure-vcore")
            facts.Add(new()
            {
                Source = "config", Key = "SERVER_HARDWARE", Value = 8,
                Metadata = new Dictionary<string, double> { ["vcore_count"] = 8 },
            });
        if (platform == "azure-dtu")
            facts.Add(new() { Source = "config", Key = "SERVER_EDITION", Value = 5 });

        new FactScorer().ScoreAll(facts);
        stories = new InferenceEngine(new RelationshipGraph()).BuildStories(facts);
        return maxMemory;
    }

    /// <summary>#14428: the card for a cap above RAM states both figures and never calls the setting unconfigured or a default.</summary>
    [Fact]
    public void MaxMemoryFactCard_WithACapAboveRam_StatesBothFigures_AndNoDefault()
    {
        var facts = new Dictionary<string, Fact>
        {
            ["MEMORY_TOTAL_PHYSICAL_MB"] = new() { Source = "memory", Key = "MEMORY_TOTAL_PHYSICAL_MB", Value = 65_536 },
            ["CONFIG_MAX_MEMORY_MB"] = new() { Source = "config", Key = "CONFIG_MAX_MEMORY_MB", Value = 98_304 },
        };

        var advice = FactAdvice.Compose("CONFIG_MAX_MEMORY_MB", facts)!;

        foreach (var text in new[] { advice.Headline, advice.Investigation })
        {
            Assert.Contains(98_304.ToString("N0"), text, StringComparison.Ordinal);
            Assert.Contains(65_536.ToString("N0"), text, StringComparison.Ordinal);
        }
        var card = $"{advice.Headline} {advice.Investigation} {advice.Remediation}";
        Assert.DoesNotContain("unconfigured", card, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("default", card, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("'max server memory (MB)', 58982", advice.Remediation, StringComparison.Ordinal);
    }

    /// <summary>#14465: SQL Server refuses a max server memory below min server memory, so the card and the audit row name a min above the suggested cap.</summary>
    [Theory]
    [InlineData(30_720, true)]
    [InlineData(1_024, false)]
    public void TheMaxMemoryAdvice_NamesAMinServerMemoryAboveTheSuggestedCap(double minMb, bool named)
    {
        var facts = new Dictionary<string, Fact>
        {
            ["MEMORY_TOTAL_PHYSICAL_MB"] = new() { Source = "memory", Key = "MEMORY_TOTAL_PHYSICAL_MB", Value = 32_768 },
            ["CONFIG_MAX_MEMORY_MB"] = new() { Source = "config", Key = "CONFIG_MAX_MEMORY_MB", Value = 49_152 },
            ["CONFIG_MIN_MEMORY_MB"] = new() { Source = "config", Key = "CONFIG_MIN_MEMORY_MB", Value = minMb },
        };

        string[] texts = [FactAdvice.Compose("CONFIG_MAX_MEMORY_MB", facts)!.Remediation, Assert.Single(ConfigAudit.Build(facts, 32_768)).Recommendation];

        Assert.All(texts, text => Assert.Equal(named, text.Contains("5831", StringComparison.Ordinal)));
        Assert.All(texts, text => Assert.Equal(named, text.Contains("30,720", StringComparison.Ordinal)));
    }

    /// <summary>#7699 item 6: " of N MB physical RAM" read as if the unlimited default were the size of the server. A set cap keeps the
    /// "of" wording; the unlimited default states the RAM as a fact about the server.</summary>
    [Theory]
    [InlineData(2147483647L, "max server memory is at its unlimited default, on a server with 2,000 MB of physical RAM.")]
    [InlineData(51200L, "max server memory is set to 51,200 MB of 2,000 MB physical RAM.")]
    public void MemoryPressureAdvice_StatesTheMaxMemoryAndRam_WithoutReadingTheDefaultAsTheServerSize(long cap, string expected)
    {
        var facts = new Dictionary<string, Fact>
        {
            ["MEMORY_TOTAL_PHYSICAL_MB"] = new() { Source = "memory", Key = "MEMORY_TOTAL_PHYSICAL_MB", Value = 2000 },
            ["CONFIG_MAX_MEMORY_MB"] = new() { Source = "config", Key = "CONFIG_MAX_MEMORY_MB", Value = cap },
        };

        var advice = FactAdvice.Compose("PAGEIOLATCH_SH", facts)!;

        Assert.Contains(expected, advice.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("default of", advice.Remediation, StringComparison.Ordinal);
    }

    /// <summary>The above-guidance MAXDOP note names the figure it used, as the MAXDOP 0 warning does, including the vCores case.</summary>
    [Theory]
    [InlineData(false, "logical processors")]
    [InlineData(true, "vCores")]
    public void MaxdopMessages_NameTheFigureTheyUsed_TheSameWayInBothBranches(bool fromVcores, string expectedSource)
    {
        var basis = new FactRemediation.MaxdopBasis(16, fromVcores);

        var above = ConfigAuditGuidance.MaxdopAboveMessage(16, 8, basis);
        var unlimited = ConfigAuditGuidance.MaxdopUnlimitedMessage(8, basis);

        Assert.Contains("guidance of 8", above, StringComparison.Ordinal);
        Assert.Contains(expectedSource, above, StringComparison.Ordinal);
        Assert.Contains("Start with 8", unlimited, StringComparison.Ordinal);
        Assert.Contains(expectedSource, unlimited, StringComparison.Ordinal);
    }
}
