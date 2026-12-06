using System;
using System.Collections.Generic;
using System.Drawing;

namespace UiWalk;

/// <summary>The rectangle rule of the cut-off check (#10500), on its own so Lite.Tests compiles it and tests it with plain rectangles.</summary>
internal static class CutOffGeometry
{
    /// <summary>A child can reach this far past its parent before it counts as cut off: borders and rounding.</summary>
    public const int TolerancePx = 2;

    /// <summary>How far <paramref name="child"/> reaches past <paramref name="parent"/>'s edges, as the words a finding uses. Empty when
    /// it stays inside (within the tolerance) and when it lies wholly outside the parent: a child with no overlap at all is not a
    /// clipped child, it is a read taken while WPF recycled the row it belongs to, before the rectangles settled. A recycled row of
    /// a scrolled grid reported "Text 'pg_deadlocks' reaches 110px past the top of its parent" for a grid that was drawn
    /// correctly. A child that overlaps the parent and reaches past an edge is still listed.</summary>
    public static List<string> Parts(Rectangle child, Rectangle parent)
    {
        var parts = new List<string>();
        foreach (var (_, text) in Overshoots(child, parent)) parts.Add(text);
        return parts;
    }

    private enum Side { Right, Left, Bottom, Top }

    private static List<(Side Side, string Text)> Overshoots(Rectangle child, Rectangle parent)
    {
        var parts = new List<(Side, string)>();
        if (!child.IntersectsWith(parent)) return parts;
        if (child.Right - parent.Right > TolerancePx) parts.Add((Side.Right, (child.Right - parent.Right) + "px past the right"));
        if (parent.Left - child.Left > TolerancePx) parts.Add((Side.Left, (parent.Left - child.Left) + "px past the left"));
        if (child.Bottom - parent.Bottom > TolerancePx) parts.Add((Side.Bottom, (child.Bottom - parent.Bottom) + "px past the bottom"));
        if (parent.Top - child.Top > TolerancePx) parts.Add((Side.Top, (parent.Top - child.Top) + "px past the top"));
        return parts;
    }

    /// <summary>The same rule as <see cref="Parts(Rectangle, Rectangle)"/>, kept only on the sides of <paramref name="parent"/> that show.
    /// <paramref name="parent"/> is clipped to every rectangle in <paramref name="visibleAreas"/> (the window and each viewport ancestor,
    /// see <see cref="VisibleAreas"/>, #10505). A parent with nothing left visible gives no finding, so a cell below a grid's last
    /// visible row, or past the window's edge, is not reported for text a DataGridCell clips by design. For a parent that shows, the
    /// child is measured against the whole parent, so the amount is the real overflow, and a side is kept only when the parent's own
    /// edge on that side is on screen. A child that runs past a parent flush with the window's edge is a finding, and a parent whose
    /// edge the window cuts judges nothing on that side. The child is not clipped: clipping it to the areas hid a child running past a
    /// parent flush with the window and cut every amount down to the gap between the parent and the window (review of #10508).</summary>
    public static List<string> Parts(Rectangle child, Rectangle parent, IEnumerable<Rectangle> visibleAreas)
    {
        var shown = parent;
        foreach (var area in visibleAreas)
        {
            shown = Rectangle.Intersect(shown, area);
            if (shown.Width <= 0 || shown.Height <= 0) return new List<string>();
        }

        var parts = new List<string>();
        foreach (var (side, text) in Overshoots(child, parent))
        {
            var onScreen = side switch
            {
                Side.Right => parent.Right <= shown.Right,
                Side.Left => parent.Left >= shown.Left,
                Side.Bottom => parent.Bottom <= shown.Bottom,
                _ => parent.Top >= shown.Top,
            };
            if (onScreen) parts.Add(text);
        }

        return parts;
    }

    /// <summary>One element of a frame as the viewport rule needs it: its rectangle, its type and class, and the index of its parent in
    /// the same list (negative for the root).</summary>
    public readonly record struct Ancestor(Rectangle Rect, string ControlType, string ClassName, int Parent);

    /// <summary>Controls whose rectangle is a real viewport: what is inside them shows only where they do (#10505). Only these clip the
    /// cut-off check. Others look like hosts but are not viewports in WPF's UI Automation tree, and clipping to them makes the check
    /// go blind:
    /// - DataGridRow and DataGridCellsPresenter: a cell's bottom is its row's bottom, so text running past the cell's bottom was
    ///   clipped to the row and never listed, the #10504 shape the check is there to find (review of #10508, B1).
    /// - TabItem and Tab: the selected TabItem holds its whole page as descendants under a header-sized rectangle, so every parent
    ///   on a tab page was clipped to the header strip, nothing was left visible, and no page raised a finding (B2).
    /// - Header, TitleBar, DataGridColumnHeadersPresenter and VirtualizingStackPanel are sized to their own content, not to what
    ///   shows of the rows or page they hold.</summary>
    private static readonly HashSet<string> s_viewportClasses = new(StringComparer.OrdinalIgnoreCase)
    {
        "ScrollViewer", "DataGrid", "DataGridRowsPresenter", "ListBox", "ListView", "TreeView",
    };

    private static readonly HashSet<string> s_viewportTypes = new(StringComparer.Ordinal) { "List", "DataGrid", "Table", "Tree" };

    /// <summary>The rectangles the user sees a parent's content through, nearest first: the window (the element at index 0) and each
    /// ancestor above <paramref name="parent"/> that is a viewport (#10505). Every one is used, not only the nearest: a realized row
    /// just below a grid's last visible row sits inside its own row host, and only the grid's rectangle shows that none of it is on
    /// screen. The parent itself is not an area here, or it was skipped.</summary>
    public static List<Rectangle> VisibleAreas(IReadOnlyList<Ancestor> frame, int parent)
    {
        var areas = new List<Rectangle>();
        for (var a = frame[parent].Parent; a >= 0; a = frame[a].Parent)
        {
            var host = frame[a];
            if (a == 0 || s_viewportTypes.Contains(host.ControlType) || s_viewportClasses.Contains(host.ClassName)) areas.Add(host.Rect);
        }

        return areas;
    }
}
