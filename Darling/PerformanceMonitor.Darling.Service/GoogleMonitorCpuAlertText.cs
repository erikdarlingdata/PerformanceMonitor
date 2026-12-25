using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The High CPU alert's text for a Cloud SQL or AlloyDB instance (#13213). <c>pg_cpu_utilization</c> rows are Google Cloud Monitoring
/// readings, a share of fixed compute, so the text never says ACU capacity or "allocated capacity".
/// </summary>
internal static class GoogleMonitorCpuAlertText
{
    internal static string Detail(double cpuPercent, int thresholdPercent, int sustainedSamples) =>
        $"  Google Cloud Monitoring CPU: {cpuPercent:F0}% of the server's compute\n"
        + $"  Threshold: {thresholdPercent}%\n"
        + $"  Sustained: {sustainedSamples} consecutive samples";

    internal static string Short(double cpuPercent, int thresholdPercent) =>
        $"Google Cloud Monitoring CPU at {cpuPercent:F0}% (threshold: {thresholdPercent}%)";

    internal static string Resolved(string serverName, double cpuPercent) =>
        $"{serverName}: Google Cloud Monitoring CPU back to {cpuPercent:F0}%";
}
