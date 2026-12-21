namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #8115: the Query Tag Usage window's answer on a store that defines no query tag. Every row would be untagged and every
/// untagged figure would equal its total, so the window says that once. The sentence is
/// <c>QueryTagUsageLabels.NoTagsWindowMessage</c>, shared with Lite's window and following the MCP tools' and web page's (#8083).
/// </summary>
public static class QueryTagUsageText
{
    public const string NoTagsMessage = PerformanceMonitor.Common.QueryTagUsageLabels.NoTagsWindowMessage;

    /// <summary>The whole answer when <paramref name="tagCount"/> is zero, else null and the tables are built.</summary>
    public static string? NoTagsAnswer(int tagCount) => tagCount <= 0 ? NoTagsMessage : null;
}
