using System.Drawing;
using System.Runtime.InteropServices;

namespace UiWalk;

/// <summary>The few Win32 reads the walk needs: the real screen size and its work area. The process is made per-monitor DPI
/// aware first, so the pixels UI Automation reports and the pixels a screenshot holds are the same pixels.</summary>
internal static class Native
{
    [DllImport("user32.dll")] private static extern bool SetProcessDpiAwarenessContext(IntPtr value);
    [DllImport("user32.dll")] private static extern int GetSystemMetrics(int index);
    [DllImport("user32.dll")] private static extern IntPtr GetForegroundWindow();
    [DllImport("user32.dll")] private static extern bool SystemParametersInfo(uint action, uint param, out RECT rect, uint winIni);

    [StructLayout(LayoutKind.Sequential)]
    private struct RECT { public int Left, Top, Right, Bottom; }

    public static void MakeDpiAware()
    {
        // DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2
        try { SetProcessDpiAwarenessContext(new IntPtr(-4)); } catch (EntryPointNotFoundException) { /* an old Windows: coordinates stay as they are */ }
    }

    /// <summary>The top-level window that holds the keyboard focus, or zero when there is none.</summary>
    public static IntPtr Foreground() => GetForegroundWindow();

    /// <summary>The primary screen.</summary>
    public static Size Screen() => new(GetSystemMetrics(0), GetSystemMetrics(1));

    /// <summary>All screens together: what a screenshot can reach.</summary>
    public static Rectangle VirtualScreen() => new(GetSystemMetrics(76), GetSystemMetrics(77), GetSystemMetrics(78), GetSystemMetrics(79));

    /// <summary>The primary screen without the taskbar.</summary>
    public static Rectangle WorkArea()
    {
        // SPI_GETWORKAREA
        if (SystemParametersInfo(48, 0, out var r, 0)) return Rectangle.FromLTRB(r.Left, r.Top, r.Right, r.Bottom);
        var s = Screen();
        return new Rectangle(0, 0, s.Width, s.Height);
    }
}
