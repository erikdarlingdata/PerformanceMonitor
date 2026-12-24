using System;

namespace PerformanceMonitor.Ui;

/// <summary>
/// App-supplied conversion from a server-time DateTime to the user's display-mode time. Set once at startup, and defaults
/// to identity so the lib works without wiring.
/// </summary>
public static class UiTimeContext
{
    public static Func<DateTime, DateTime> ConvertForDisplay { get; set; } = static t => t;
}
