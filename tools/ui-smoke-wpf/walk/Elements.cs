using System.Drawing;
using FlaUI.Core.AutomationElements;
using FlaUI.Core.Definitions;

namespace UiWalk;

/// <summary>One element the walk saw on screen: what UI Automation says about it, plus the tree position the report needs.</summary>
internal sealed class Node
{
    public int Index { get; init; }
    public int Parent { get; init; }
    public string ControlType { get; init; } = "";
    public string AutomationId { get; init; } = "";
    public string ClassName { get; init; } = "";
    public string Name { get; init; } = "";
    public Rectangle Rect { get; init; }
    public int ChildCount { get; set; }
    public AutomationElement? Element { get; init; }

    public bool IsLeaf => ChildCount == 0;
}

internal static class Elements
{
    /// <summary>The most elements one frame records. A grid with a very long row list is virtualized, so a real page stays far
    /// below this; the cap only stops a runaway tree from holding the walk up.</summary>
    public const int MaxNodes = 3000;
    private const int MaxDepth = 40;

    /// <summary>Reads every visible element under <paramref name="root"/>: not offscreen, with an area, and touching the root's
    /// rectangle. An element that fails to read (the app closed it between two calls) is left out, not an error.</summary>
    public static List<Node> Dump(AutomationElement root)
    {
        var list = new List<Node>();
        var window = Rect(root);
        void Visit(AutomationElement el, int parent, int depth)
        {
            if (list.Count >= MaxNodes || depth > MaxDepth) return;
            var n = Read(el, list.Count, parent, parent < 0 ? null : window);
            if (n is null) return;
            list.Add(n);
            if (parent >= 0) list[parent].ChildCount++;

            AutomationElement[] kids;
            try { kids = el.FindAllChildren(); }
            catch (Exception) { return; }
            foreach (var k in kids) Visit(k, n.Index, depth + 1);
        }

        Visit(root, -1, 0);
        return list;
    }

    public static Rectangle Rect(AutomationElement el)
    {
        try { return el.Properties.BoundingRectangle.ValueOrDefault; }
        catch (Exception) { return Rectangle.Empty; }
    }

    private static Node? Read(AutomationElement el, int index, int parent, Rectangle? within)
    {
        try
        {
            if (parent >= 0 && el.Properties.IsOffscreen.ValueOrDefault) return null;
            var r = el.Properties.BoundingRectangle.ValueOrDefault;
            if (r.Width <= 0 || r.Height <= 0) return null;
            if (within is { } w && !w.IntersectsWith(r)) return null;
            return new Node
            {
                Index = index,
                Parent = parent,
                ControlType = el.Properties.ControlType.ValueOrDefault.ToString(),
                AutomationId = el.Properties.AutomationId.ValueOrDefault ?? "",
                ClassName = el.Properties.ClassName.ValueOrDefault ?? "",
                Name = Truncate(el.Properties.Name.ValueOrDefault ?? "", 120),
                Rect = r,
                Element = el,
            };
        }
        catch (Exception)
        {
            return null;
        }
    }

    private static string Truncate(string s, int max) => s.Length <= max ? s : s[..max];

    /// <summary>Reads <paramref name="child"/> and <paramref name="parent"/> again and says whether the child still reaches past the
    /// parent. A virtualized row WPF recycled while <see cref="Dump"/> ran has settled by now, so a stale read no longer shows the
    /// cut-off, and a real clip still does (#10500). An element that cannot be read any more reads as an empty rectangle, which
    /// overlaps nothing, so a row that went away is not a finding.</summary>
    public static bool StillCutOff(Node child, Node parent)
    {
        if (child.Element is null || parent.Element is null) return true;
        return CutOffGeometry.Parts(Rect(child.Element), Rect(parent.Element)).Count > 0;
    }

    /// <summary>The layout as text: two reads that give the same text mean the rectangles have stopped moving.</summary>
    public static string Signature(List<Node> nodes) =>
        string.Join("|", nodes.Select(n => n.ControlType + "/" + n.AutomationId + "/" + n.Rect.X + "," + n.Rect.Y + "," + n.Rect.Width + "," + n.Rect.Height));

    /// <summary>Whether two automation elements are the same element, by runtime id.</summary>
    public static bool Same(AutomationElement? a, AutomationElement? b)
    {
        if (a is null || b is null) return false;
        try
        {
            var ra = a.Properties.RuntimeId.ValueOrDefault;
            var rb = b.Properties.RuntimeId.ValueOrDefault;
            return ra is { Length: > 0 } && rb is { Length: > 0 } && ra.SequenceEqual(rb);
        }
        catch (Exception)
        {
            return false;
        }
    }

    public static bool IsTab(AutomationElement el)
    {
        try { return el.Properties.ControlType.ValueOrDefault == ControlType.Tab; }
        catch (Exception) { return false; }
    }
}
