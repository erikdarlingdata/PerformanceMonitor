using System.Xml;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// The one reader configuration the system_health export reads event XML with.
/// </summary>
internal static class SystemHealthXml
{
    /// <summary>
    /// The longest event document the export reads. Real events stay in the hundreds of kilobytes, so 16 million characters
    /// only bounds the tree a hostile or corrupt row can build. A longer document makes the reader throw, and the caller
    /// skips the row and counts it as missing_content_count in the manifest.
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
