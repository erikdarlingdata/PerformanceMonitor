using System.Xml;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// The one reader configuration the system_health export reads event XML with.
/// </summary>
internal static class SystemHealthXml
{
    /// <summary>
    /// The longest event document the export reads. A real system_health event is well under 1 MB: the largest are the
    /// component-health and deadlock-report events, in the hundreds of kilobytes. 16 million characters is far above
    /// that and still bounds the tree one hostile or corrupt row can build. A longer document makes the reader throw,
    /// which every caller already treats as an unparseable row: it is skipped and counted as missing_content_count in
    /// the manifest, and the rest of the table is exported.
    /// </summary>
    public const long MaxCharactersInDocument = 16_000_000;

    /// <summary>
    /// CheckCharacters is off because real wait_info sql_text carries control characters that SQL Server writes as
    /// &amp;#x01;-style references, which a default reader rejects.
    /// </summary>
    public static XmlReaderSettings CreateReaderSettings() => new()
    {
        CheckCharacters = false,
        DtdProcessing = DtdProcessing.Prohibit,
        MaxCharactersInDocument = MaxCharactersInDocument,
    };

    /// <summary>
    /// Removes NUL from a parsed text field. <c>&amp;#x00;</c> decodes to NUL when CheckCharacters is off, and a NUL in a
    /// string column breaks downstream filters. Null stays null.
    /// </summary>
    public static string? StripNul(string? value) =>
        value is not null && value.Contains('\0') ? value.Replace("\0", string.Empty, StringComparison.Ordinal) : value;
}
