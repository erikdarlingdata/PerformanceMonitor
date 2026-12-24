/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12973: the closing message of the Viewer's Import Settings gives each kind of result a line of its own.</summary>
public sealed class ViewerSettingsImportOutcomeTests
{
    [Fact]
    public void ClosingMessage_CountsImportedSkippedAndRefusedApart_AndNamesWhatFailed()
    {
        var outcome = new ViewerSettingsImportOutcome
        {
            Imported = 5,
            Skipped = 1,
            Refused = 2,
            ProfilesImported = 3,
            ProfilesSkipped = 4,
            ProfilesRefused = 6,
            ProfilesProblem = "bad json",
            ServersMissingProfile = 1,
            StoreProblem = "store down",
            NotCopied = ["viewer-settings.json"],
        };

        var lines = outcome.ClosingMessage().Split('\n');

        Assert.Contains("Imported 5 server definitions.", lines);
        Assert.Contains("Skipped 1 already-configured server.", lines);
        Assert.Contains(lines, l => l.StartsWith("2 not imported: the host is not allowed", StringComparison.Ordinal));
        Assert.Contains("Imported 3 credential profiles.", lines);
        Assert.Contains(lines, l => l.StartsWith("Skipped 4 credential profiles", StringComparison.Ordinal));
        Assert.Contains(lines, l => l.StartsWith("6 credential profiles not imported", StringComparison.Ordinal));
        Assert.Contains(lines, l => l.Contains("viewer-profiles.json could not be imported (bad json)", StringComparison.Ordinal));
        Assert.Contains(lines, l => l.StartsWith("1 server here names a credential profile that is missing", StringComparison.Ordinal));
        Assert.Contains(lines, l => l.EndsWith("store down", StringComparison.Ordinal));
        Assert.Contains(lines, l => l.StartsWith("Not copied: viewer-settings.json", StringComparison.Ordinal));
        Assert.True(outcome.HasProblems);
        Assert.False(new ViewerSettingsImportOutcome { Imported = 5, Skipped = 1, ProfilesSkipped = 4 }.HasProblems);
    }
}
