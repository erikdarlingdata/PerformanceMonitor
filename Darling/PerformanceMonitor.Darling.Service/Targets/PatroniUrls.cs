using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>The one split of a server entry's Patroni address text (#12875).</summary>
internal static class PatroniUrls
{
    /// <summary>
    /// 1 to 5 absolute http or https base addresses separated by commas, or null when the text holds anything else (no path,
    /// query or user name).
    /// </summary>
    public static IReadOnlyList<Uri>? Parse(string? text)
    {
        var parts = (text ?? string.Empty).Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        if (parts.Length is < 1 or > PatroniOptions.MaxAddresses)
        {
            return null;
        }

        var addresses = new List<Uri>(parts.Length);
        foreach (var part in parts)
        {
            if (!Uri.TryCreate(part, UriKind.Absolute, out var address)
                || (address.Scheme != Uri.UriSchemeHttp && address.Scheme != Uri.UriSchemeHttps)
                || address.UserInfo.Length > 0 || address.PathAndQuery != "/" || address.Fragment.Length > 0)
            {
                return null;
            }

            addresses.Add(address);
        }

        return addresses;
    }
}
