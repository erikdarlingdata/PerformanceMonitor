using System;
using System.Collections.Generic;

namespace UiWalk;

/// <summary>The rule that says a page is still loading (#10506), on its own so Lite.Tests compiles it and tests it with plain strings.</summary>
internal static class LoadingRule
{
    /// <summary>How long the walker waits for a page that reads Loading before it saves the frame anyway.</summary>
    public static readonly TimeSpan MaxWait = TimeSpan.FromSeconds(30);

    /// <summary>True when any of the page's visible texts starts with "Loading" (ordinal, ignoring case, leading blanks skipped):
    /// "Loading the fleet.", "Loading recommendations." and "Loading..." are placeholders a page shows until its data arrives.
    /// "Loaded 3 servers" and an empty list are not.</summary>
    public static bool StillLoading(IEnumerable<string> visibleTexts)
    {
        foreach (var t in visibleTexts)
            if (t is not null && t.AsSpan().TrimStart().StartsWith("Loading", StringComparison.OrdinalIgnoreCase)) return true;
        return false;
    }
}
