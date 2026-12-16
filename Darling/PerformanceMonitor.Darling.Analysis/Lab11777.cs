using System.Linq;

namespace PerformanceMonitor.Darling.Analysis;

/* LAB ONLY (#11777), removed before the ship commit. */
public static class Lab11777
{
    public static string Variant => System.Environment.GetEnvironmentVariable("PM_LAB_VARIANT") ?? "base";

    public static bool Has(string flag) => Variant.Split('+').Contains(flag);

    public static string Describe(PerformanceMonitor.Analysis.ReadTimeline? t) =>
        t is null ? "" : string.Join("; ", t.Snapshot().Select(x => $"{x.Name}@{x.StartOffsetMs}+{x.ElapsedMs}"));

    public static void Write(string line)
    {
        if (System.Environment.GetEnvironmentVariable("PM_LAB_OUT") is { Length: > 0 } path)
        {
            lock (typeof(Lab11777))
                System.IO.File.AppendAllText(path, System.DateTime.UtcNow.ToString("HH:mm:ss.fff") + " " + line + System.Environment.NewLine);
        }
    }
}
