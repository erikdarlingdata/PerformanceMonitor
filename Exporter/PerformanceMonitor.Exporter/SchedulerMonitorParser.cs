using System.Xml;
using System.Xml.Linq;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// The raw counters of one scheduler monitor event, as <c>system_health_cpu</c> exports them.
/// </summary>
public sealed record SchedulerMonitorCpuRecord
{
    public long? RecordId { get; init; }
    public long? ProcessUtilization { get; init; }
    public long? SystemIdle { get; init; }
    public long? MemoryUtilization { get; init; }
    public long? UserModeTime { get; init; }
    public long? KernelModeTime { get; init; }
    public long? PageFaults { get; init; }
    public long? WorkingSetDelta { get; init; }
}

/// <summary>
/// Reads the counters of a scheduler monitor event in the units the event carries. The shared
/// <see cref="PerformanceMonitor.Common.SystemHealthParser.ParseSchedulerIssue"/> converts them (bytes to MB, 100 ns units to
/// ms) and leaves out the record id, and the exported columns hold the raw values.
/// </summary>
public static class SchedulerMonitorParser
{
    private static readonly XmlReaderSettings ReaderSettings = SystemHealthXml.CreateReaderSettings();

    /// <summary>Parses the event XML. Returns null for null/blank or unparseable XML (never throws).</summary>
    public static SchedulerMonitorCpuRecord? Parse(string? eventXml)
    {
        var ev = EventRoot(eventXml);
        if (ev == null)
        {
            return null;
        }

        return new SchedulerMonitorCpuRecord
        {
            RecordId = ParseLong(DataValue(ev, "id")),
            ProcessUtilization = ParseLong(DataValue(ev, "process_utilization")),
            SystemIdle = ParseLong(DataValue(ev, "system_idle")),
            MemoryUtilization = ParseLong(DataValue(ev, "memory_utilization")),
            UserModeTime = ParseUnsigned(DataValue(ev, "user_mode_time")),
            KernelModeTime = ParseUnsigned(DataValue(ev, "kernel_mode_time")),
            PageFaults = ParseLong(DataValue(ev, "page_faults")),
            WorkingSetDelta = ParseLong(DataValue(ev, "working_set_delta")),
        };
    }

    private static XElement? EventRoot(string? xml)
    {
        if (string.IsNullOrWhiteSpace(xml))
        {
            return null;
        }

        try
        {
            using var reader = XmlReader.Create(new StringReader(xml.TrimStart()), ReaderSettings);
            var root = XElement.Load(reader);
            return root.Name.LocalName == "event" ? root : root.DescendantsAndSelf("event").FirstOrDefault();
        }
        catch
        {
            return null;
        }
    }

    private static string? DataValue(XElement ev, string name) =>
        ev.Elements("data")
            .FirstOrDefault(d => string.Equals((string?)d.Attribute("name"), name, StringComparison.Ordinal))
            ?.Element("value")?.Value;

    /// <summary>An unsigned 64-bit value. One above <see cref="long.MaxValue"/> is negative, as in the shared parser.</summary>
    private static long? ParseUnsigned(string? s) =>
        ulong.TryParse(s, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var v)
            ? unchecked((long)v)
            : null;

    private static long? ParseLong(string? s) =>
        long.TryParse(s, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var v)
            ? v
            : (long?)null;
}
