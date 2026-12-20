using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The High CPU alert's text for an Azure flexible server (#12299), whose <c>pg_cpu_utilization</c> rows are Azure Monitor <c>cpu_percent</c>
/// readings: a share of the server's fixed compute, so the text names that source and never the ACU capacity or "allocated capacity" the
/// AWS arms say.
/// </summary>
internal static class AzureMonitorCpuAlertText
{
    internal static string Detail(double cpuPercent, int thresholdPercent, int sustainedSamples) =>
        $"  Azure Monitor CPU: {cpuPercent:F0}% of the server's compute\n"
        + $"  Threshold: {thresholdPercent}%\n"
        + $"  Sustained: {sustainedSamples} consecutive samples";

    internal static string Short(double cpuPercent, int thresholdPercent) =>
        $"Azure Monitor CPU at {cpuPercent:F0}% (threshold: {thresholdPercent}%)";

    internal static string Resolved(string serverName, double cpuPercent) =>
        $"{serverName}: Azure Monitor CPU back to {cpuPercent:F0}%";
}
