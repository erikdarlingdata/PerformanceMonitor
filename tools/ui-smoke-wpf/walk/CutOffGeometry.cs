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
        if (!child.IntersectsWith(parent)) return parts;
        if (child.Right - parent.Right > TolerancePx) parts.Add((child.Right - parent.Right) + "px past the right");
        if (parent.Left - child.Left > TolerancePx) parts.Add((parent.Left - child.Left) + "px past the left");
        if (child.Bottom - parent.Bottom > TolerancePx) parts.Add((child.Bottom - parent.Bottom) + "px past the bottom");
        if (parent.Top - child.Top > TolerancePx) parts.Add((parent.Top - child.Top) + "px past the top");
        return parts;
    }

    /// <summary>The same rule as <see cref="Parts(Rectangle, Rectangle)"/> on the part of both rectangles the user can see: each is
    /// clipped to every rectangle in <paramref name="visibleAreas"/> (the window and each scrolling or framing ancestor, #10505).
    /// A parent with nothing left visible gives no finding, so a cell below a grid's last visible row, or past the window's edge,
    /// is not reported for text a DataGridCell clips by design. A cell that is on screen and cuts its text is still listed.</summary>
    public static List<string> Parts(Rectangle child, Rectangle parent, IEnumerable<Rectangle> visibleAreas)
    {
        foreach (var area in visibleAreas)
        {
            parent = Rectangle.Intersect(parent, area);
            if (parent.Width <= 0 || parent.Height <= 0) return new List<string>();
            child = Rectangle.Intersect(child, area);
            // Nothing of the child is on screen. Intersect leaves Rectangle.Empty (at 0,0) for a child wholly outside the area, and that
            // is not a rectangle to judge against the parent.
            if (child.Width <= 0 || child.Height <= 0) return new List<string>();
        }

        return Parts(child, parent);
    }
}
