using System;
using System.Collections.Generic;
using System.Text.RegularExpressions;

namespace UiWalk;

/// <summary>How the walk reads a server list that scrolls (#10507). The picker is a virtualizing ListBox, so UI Automation exposes only the
/// rows it has realized and one read of it misses every row below them. The rules are on their own so Lite.Tests compiles them and
/// tests them with a fake list.</summary>
internal static class PickerRows
{
    /// <summary>The most scroll steps one read or search takes. A page of the picker holds a handful of rows, so this covers a list of
    /// several thousand servers and still ends a list whose scroll position never settles.</summary>
    public const int MaxSteps = 400;

    /// <summary>Every name the picker holds, in list order, each once. <paramref name="readVisible"/> returns the names of the rows realized
    /// now. <paramref name="scrollOneStep"/> moves the list one page down and returns whether the position moved. The loop reads, then
    /// scrolls, and ends when the position does not move (the end of the range), when a stop adds no name the loop has not seen, or
    /// after <paramref name="maxSteps"/> steps. The caller folds its time limit into <paramref name="scrollOneStep"/> by returning false.</summary>
    public static List<string> Collect(Func<IReadOnlyList<string>> readVisible, Func<bool> scrollOneStep, int maxSteps = MaxSteps)
    {
        var all = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var step = 0; step <= maxSteps; step++)
        {
            var added = false;
            foreach (var name in readVisible())
            {
                if (name.Length > 0 && seen.Add(name))
                {
                    all.Add(name);
                    added = true;
                }
            }

            if (!added && step > 0) break;
            if (!scrollOneStep()) break;
        }

        return all;
    }

    /// <summary>Scrolls until <paramref name="isRealized"/> says the row wanted is realized. True when it is, checked before the first
    /// step, so a row on screen costs no scroll. False when the position stops moving or <paramref name="maxSteps"/> steps pass.</summary>
    public static bool ScrollUntil(Func<bool> isRealized, Func<bool> scrollOneStep, int maxSteps = MaxSteps)
    {
        for (var step = 0; step <= maxSteps; step++)
        {
            if (isRealized()) return true;
            if (!scrollOneStep()) return isRealized();
        }

        return false;
    }

    private static readonly Regex s_serverCount = new(@"^\s*Servers:\s*(\d+)(?:\s+of\s+(\d+))?\s*$", RegexOptions.Compiled | RegexOptions.IgnoreCase);

    /// <summary>The number of rows the Viewer's sidebar label "Servers: N" (or "Servers: N of M" while a search narrows the list) says the
    /// list holds: N, the rows shown. Null when the text is not that shape.</summary>
    public static int? ShownCount(string? labelText)
    {
        var m = s_serverCount.Match(labelText ?? "");
        return m.Success ? int.Parse(m.Groups[1].Value) : null;
    }
}
