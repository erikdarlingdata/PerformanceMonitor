using System;
using System.Collections.Generic;

namespace UiWalk;

/// <summary>Which tab of a strip the walk takes next (#10500).</summary>
internal static class StripOrder
{
    /// <summary>What names a tab in the walk's own count of visits: its automation id, else its name, else empty. A tab's name can
    /// change while the walk runs (the Collection Health tab's header gains "(stopped)" or "(N no permission)" on a refresh), and a
    /// renamed tab keyed by name reads as a new tab and is visited twice (#10500). The automation id is the tab's x:Name and does not
    /// change. A tab without one (a server tab opened at runtime) keeps keying by its name.</summary>
    public static string Key(string? automationId, string? name)
    {
        if (!string.IsNullOrWhiteSpace(automationId)) return automationId;
        return string.IsNullOrWhiteSpace(name) ? "" : name;
    }

    /// <summary>The index of the first tab in <paramref name="names"/> the walk has not handled yet, or -1 when it has handled them
    /// all. <paramref name="handled"/> counts, per name, how many tabs of that name the walk has taken, so two tabs with one name are
    /// two visits and the n-th occurrence of a name is told from the others. The strip is read again before every step and a tab
    /// can appear anywhere in it: picking by name instead of by position visits a tab that shows up in the middle once, where an
    /// index would visit the tab now at the current position twice and skip the new one.</summary>
    public static int NextUnvisited(IReadOnlyList<string> names, IReadOnlyDictionary<string, int> handled)
    {
        var seen = new Dictionary<string, int>(StringComparer.Ordinal);
        for (var i = 0; i < names.Count; i++)
        {
            seen.TryGetValue(names[i], out var occurrence);
            seen[names[i]] = occurrence + 1;
            handled.TryGetValue(names[i], out var taken);
            if (occurrence >= taken) return i;
        }

        return -1;
    }
}
