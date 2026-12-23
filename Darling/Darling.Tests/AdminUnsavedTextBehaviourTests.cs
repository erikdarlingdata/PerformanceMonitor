/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using Xunit;

namespace Darling.Tests;

/// <summary>#12970, run under Node through the admin harness: typed profile and note text is neither lost nor saved for another scope.</summary>
[Trait("Cost", "Slow")]
public sealed class AdminUnsavedTextBehaviourTests
{
    [Fact]
    public void AProfileText_StaysWithItsScope_AndSurvivesARefusedSave()
    {
        var page = AdminServerEditBehaviourTests.Run("profileConflict");

        Assert.Equal("", page.GetProperty("otherScope").GetString());
        Assert.Equal("mine", page.GetProperty("back").GetString());
        Assert.Equal("mine", page.GetProperty("kept").GetString());
        Assert.Equal("theirs", Assert.Single(page.GetProperty("theirs").EnumerateArray()).GetString());
        Assert.Equal(["2026-01-01T00:00:00Z", "2026-02-02T00:00:00Z"], page.GetProperty("versions").EnumerateArray().Select(v => v.GetString()!));
    }

    [Fact]
    public void ANoteForAServerThatIsGone_IsNotWrittenForTheFleet()
    {
        var page = AdminServerEditBehaviourTests.Run("noteServerGone");

        Assert.Equal("The note was not written. Choose the fleet or a server in About.", page.GetProperty("status").GetString());
        Assert.Equal(0, page.GetProperty("writes").GetInt32());
    }
}
