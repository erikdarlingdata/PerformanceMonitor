namespace PerformanceMonitor.Ui;

/// <summary>
/// Lenient parsing and display-normalization of product version strings, shared by the Dashboard and Lite UIs.
///
/// <see cref="System.Version.TryParse(string, out System.Version)"/> leaves <c>Build == -1</c> for a two-part version like
/// <c>"3.1"</c>, and the <c>Version(int, int, int)</c> constructor throws <see cref="System.ArgumentOutOfRangeException"/>
/// on a negative build, so <see cref="Parse"/> clamps it.
///
/// The installer-side twin is <c>Installer.Core.ScriptProvider.TryParseVersionCore</c>, which the UI does not reference.
/// <see cref="SingleInstanceDecision.ParseProductVersion"/> parses always-four-part assembly versions and does not clamp.
/// </summary>
public static class VersionText
{
    /// <summary>
    /// Parse a version string leniently: strip a SemVer <c>+build</c> and/or <c>-prerelease</c> suffix, and clamp <c>Build</c>
    /// up from the <c>-1</c> a two-part version parses to. Returns null for null, blank or unparseable input.
    /// </summary>
    public static System.Version? Parse(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return null;
        }

        string core = raw.Trim();

        int plus = core.IndexOf('+', System.StringComparison.Ordinal);
        if (plus >= 0)
        {
            core = core[..plus];
        }

        int dash = core.IndexOf('-', System.StringComparison.Ordinal);
        if (dash >= 0)
        {
            core = core[..dash];
        }

        if (!System.Version.TryParse(core, out var parsed))
        {
            return null;
        }

        return new System.Version(parsed.Major, parsed.Minor, System.Math.Max(parsed.Build, 0));
    }

    /// <summary>
    /// The display form of a version string: "Major.Minor.Build" when it parses ("3.1.0.0" shows "3.1.0"), otherwise the trimmed
    /// original, and <see cref="string.Empty"/> for null or blank.
    /// </summary>
    public static string Normalize(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return string.Empty;
        }

        return Parse(raw)?.ToString() ?? raw.Trim();
    }
}
