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

/// <summary>#12970, run under Node through the admin harness: typed profile text is neither lost nor saved for another scope.</summary>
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

    // #12974: pasted profile text over the limit is kept whole, counted beside the box and refused; text at the limit is saved.
    [Fact]
    public void AProfileOverTheLimit_IsNotCut_ShowsTheCount_AndIsRefused()
    {
        var page = AdminServerEditBehaviourTests.Run("profileOverLimit");
        var refused = page.GetProperty("refused");

        Assert.Equal("4001 of 4000 characters", Assert.Single(page.GetProperty("typed").EnumerateArray()).GetString());
        Assert.False(refused.GetProperty("cut").GetBoolean());
        Assert.Equal(4001, refused.GetProperty("length").GetInt32());
        Assert.Equal("4001 of 4000 characters", Assert.Single(refused.GetProperty("count").EnumerateArray()).GetString());
        Assert.Contains("The profile was not saved. Profile has 4001 characters and the limit is 4000.", refused.GetProperty("text").GetString());
        Assert.Equal(0, refused.GetProperty("writes").GetInt32());
        Assert.Empty(page.GetProperty("atLimit").EnumerateArray());
        Assert.Equal(1, page.GetProperty("writes").GetInt32());
    }
}
