namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// The header foreground and accent-edge opacity of one Plan Insights card, by whether it has anything to report: an
/// empty card goes quiet. Ported from PerformanceStudio (erikdarlingdata/PerformanceStudio@87bad14).
/// </summary>
/// <remarks>Computes only the quiet state, which changes at runtime. Accent identity is a fixed theme resource.</remarks>
public static class InsightCardStyle
{
    /// <summary>
    /// The accent edge's opacity for a card in the given state. PerformanceStudio's dimmed edge is
    /// 0.35; a populated card's edge is full strength.
    /// </summary>
    public const double QuietAccentOpacity = 0.35;
    public const double NormalAccentOpacity = 1.0;

    /// <summary>
    /// Whether a card's header draws in the muted foreground (true) or its accent colour (false). Mirrors PS's
    /// ".header:not(.empty)" / ".header.empty" selectors.
    /// </summary>
    public static bool HeaderUsesMutedForeground(bool isEmpty) => isEmpty;

    /// <summary>The accent edge's opacity for a card that is empty (<paramref name="isEmpty"/> true) or populated.</summary>
    public static double AccentOpacity(bool isEmpty) => isEmpty ? QuietAccentOpacity : NormalAccentOpacity;
}
