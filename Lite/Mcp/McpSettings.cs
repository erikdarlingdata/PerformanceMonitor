using System.Globalization;
using System.IO;
using System.Text.Json;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The MCP endpoint's settings (on/off, port, whether the write tools are served), read from the same settings.json as every other Lite setting.
///
/// <para>A broken settings.json leaves the endpoint off, Lite still starts, and every reader of this type is told which capability that
/// cost (#2431).</para>
///
/// <para>Off, because these keys are consent, address and permissions for a TCP listener. A file we cannot read supplies none, and the
/// firewall rule follows the configured port (#2414), so failing closed is the only safe answer.</para>
///
/// <para>Not by refusing to start, because Lite is the collector: a process that will not start collects and alerts on nothing, and
/// the history hole is not backfilled. #2425 made the same call for the other settings.</para>
///
/// <para><see cref="Problem"/> leaves this class so each of the three call sites names the lost capability. A disabled endpoint
/// otherwise surfaces as a refused connection on another machine.</para>
/// </summary>
internal sealed class McpSettings
{
    /// <summary>
    /// The port used when settings.json does not name one, and the value <see cref="Port"/> carries when the file could not be read.
    /// A caller that displays it must check <see cref="DisabledByUnreadableSettings"/> first.
    /// </summary>
    public const int DefaultPort = 5151;

    public bool Enabled { get; set; } = false;
    public int Port { get; set; } = DefaultPort;

    /// <summary>
    /// Whether the MCP write tools (<see cref="McpWritePolicy.WriteTools"/>) are served. Default OFF: a call to a write tool fails as an
    /// unknown tool. Read from <c>mcp_allow_writes</c> (<see cref="McpWritePolicy.WritesSetting"/>) at start, so a change needs a restart.
    /// There is no Settings window control on purpose: someone has to edit the file.
    /// </summary>
    public bool AllowWrites { get; set; } = false;

    /// <summary>
    /// #9640: whether the server admin tools (<see cref="McpWritePolicy.ServerAdminTools"/>) are also served. Default OFF. Read from
    /// <c>mcp_allow_server_admin</c> (<see cref="McpWritePolicy.ServerAdminSetting"/>) at start. It does nothing unless
    /// <see cref="AllowWrites"/> is on and a usable token is held. The twin of Darling's <c>mcp.allowServerAdmin</c>. File setting only.
    /// </summary>
    public bool AllowServerAdmin { get; set; } = false;

    /// <summary>
    /// #9640: whether <c>add_servers</c> and <c>edit_server</c> may save Windows authentication over a connection whose server identity is
    /// not verified (<c>trust_server_certificate</c> true, or <c>encrypt_mode</c> Optional). Default OFF: they refuse it before any
    /// connection test. Read from <c>mcp_allow_windows_auth_over_unverified_tls</c> (<see cref="McpUnverifiedWindowsAuthScreen.Setting"/>)
    /// at start. The twin of Darling's <c>mcp.allowWindowsAuthOverUnverifiedTls</c>. File setting only.
    /// </summary>
    public bool AllowWindowsAuthOverUnverifiedTls { get; set; } = false;

    /// <summary>
    /// Whether the state-changing investigation tools (<see cref="McpInvestigationPolicy.InvestigationTools"/>, #5820) are offered. The two
    /// investigation reads are ordinary reads (#8461). Default OFF. Read from <c>mcp_allow_investigations</c>
    /// (<see cref="McpInvestigationPolicy.InvestigationsSetting"/>) at start. Served only when this is on and <see cref="AllowWrites"/> is
    /// off (<see cref="McpInvestigationPolicy.Served"/>). They also need a token, so they are not served with mcp_allow_tokenless_loopback on.
    /// File setting only.
    /// </summary>
    public bool AllowInvestigations { get; set; } = false;

    /// <summary>
    /// Default OFF: once the MCP server is on, every request needs the token (<see cref="McpTokenStore"/>), like Darling's. On, the stored
    /// token is not read and local clients are answered without one, with the read tools only, because the write and investigation tools
    /// need a token to compare against. Darling's <c>mcp.allowTokenlessLoopback</c> differs: it applies only when no token is configured.
    /// Import Settings never brings this value in. Read from <c>mcp_allow_tokenless_loopback</c> (<see cref="AllowTokenlessLoopbackSetting"/>)
    /// at start. File setting only.
    /// </summary>
    public bool AllowTokenlessLoopback { get; set; } = false;

    /// <summary>The settings.json key for <see cref="AllowTokenlessLoopback"/>.</summary>
    public const string AllowTokenlessLoopbackSetting = "mcp_allow_tokenless_loopback";

    /// <summary>
    /// How much collected data the MCP answers hand out (#5632 on Darling, #5820 here): full (default), maskLiterals or metadataOnly. Read
    /// from <c>mcp_data_detail</c> (<see cref="DataDetailSetting"/>) at start. Any other word leaves the endpoint off and names the accepted words.
    /// </summary>
    public McpDataDetail DataDetail { get; set; } = McpDataDetail.Full;

    /// <summary>The settings.json key for <see cref="DataDetail"/>.</summary>
    public const string DataDetailSetting = "mcp_data_detail";

    /// <summary>
    /// Why the MCP configuration could not be read, or null when it could.
    ///
    /// <para>Non-null when settings.json is present and unparseable, or parses with a wrong-typed value. Both leave the endpoint off through
    /// no decision of the operator's. An absent file is not one: a first run has no settings.json.</para>
    /// </summary>
    public string? Problem { get; private set; }

    /// <summary>
    /// True when <see cref="Enabled"/> is false because the file could not be read rather than because someone turned the endpoint off (#2431).
    /// </summary>
    public bool DisabledByUnreadableSettings => Problem is not null;

    public static McpSettings Load(string configDirectory)
    {
        var path = Path.Combine(configDirectory, "settings.json");
        var read = SettingsFileGuard.Read(path);

        /* Absent is the one case that stays silent, and #2425's guard exists to keep it separable from
           the others: a first run has no file, defaults are right, and a warning would be pure noise. */
        if (read.State == SettingsFileState.Absent)
        {
            return new McpSettings();
        }

        if (read.State == SettingsFileState.Unreadable || read.Text is null)
        {
            return Lost(read.Problem ?? "the reason could not be determined");
        }

        JsonDocument doc;
        try
        {
            /* The guard already parsed this exact text with JsonNode and default options, so JsonDocument
               cannot disagree with it — but the old bare catch here is the bug being fixed, so the
               unreachable arm is routed to the loud path rather than back to silent defaults. */
            doc = JsonDocument.Parse(read.Text);
        }
        catch (JsonException ex)
        {
            return Lost(SettingsFileGuard.Describe(ex));
        }

        using (doc)
        {
            var root = doc.RootElement;

            var settings = new McpSettings();

            if (root.TryGetProperty("mcp_enabled", out var enabled))
            {
                /* Checked by kind rather than caught from GetBoolean, because the catch is what turned a
                   quoted "true" into a silently disabled endpoint. A hand-edited file is exactly where a
                   quoted boolean comes from, and #2418's sample makes hand-editing likelier, not rarer. */
                if (enabled.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                {
                    return Lost(WrongKind("mcp_enabled", enabled, "true or false"));
                }

                settings.Enabled = enabled.GetBoolean();
            }

            if (root.TryGetProperty("mcp_port", out var port))
            {
                if (port.ValueKind != JsonValueKind.Number)
                {
                    return Lost(WrongKind("mcp_port", port, "a port number"));
                }

                if (!port.TryGetInt32(out var portNumber))
                {
                    return Lost(string.Format(CultureInfo.InvariantCulture,
                        "'mcp_port' is {0}, which is not a whole port number", port.GetRawText()));
                }

                settings.Port = portNumber;
            }

            if (root.TryGetProperty("mcp_allow_writes", out var allowWrites))
            {
                /* Same kind check as mcp_enabled: a quoted "true" from a hand edit is loud, not a silent OFF. The
                   endpoint stays off with the problem named, exactly as for the other keys. */
                if (allowWrites.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                {
                    return Lost(WrongKind("mcp_allow_writes", allowWrites, "true or false"));
                }

                settings.AllowWrites = allowWrites.GetBoolean();
            }

            if (root.TryGetProperty("mcp_allow_server_admin", out var allowServerAdmin))
            {
                if (allowServerAdmin.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                {
                    return Lost(WrongKind(McpWritePolicy.ServerAdminSetting, allowServerAdmin, "true or false"));
                }

                settings.AllowServerAdmin = allowServerAdmin.GetBoolean();
            }

            if (root.TryGetProperty("mcp_allow_windows_auth_over_unverified_tls", out var allowWindowsAuth))
            {
                if (allowWindowsAuth.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                {
                    return Lost(WrongKind(McpUnverifiedWindowsAuthScreen.Setting, allowWindowsAuth, "true or false"));
                }

                settings.AllowWindowsAuthOverUnverifiedTls = allowWindowsAuth.GetBoolean();
            }

            if (root.TryGetProperty("mcp_allow_investigations", out var allowInvestigations))
            {
                if (allowInvestigations.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                {
                    return Lost(WrongKind(McpInvestigationPolicy.InvestigationsSetting, allowInvestigations, "true or false"));
                }

                settings.AllowInvestigations = allowInvestigations.GetBoolean();
            }

            if (root.TryGetProperty("mcp_allow_tokenless_loopback", out var allowTokenless))
            {
                if (allowTokenless.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                {
                    return Lost(WrongKind(AllowTokenlessLoopbackSetting, allowTokenless, "true or false"));
                }

                settings.AllowTokenlessLoopback = allowTokenless.GetBoolean();
            }

            if (root.TryGetProperty("mcp_data_detail", out var dataDetail))
            {
                if (dataDetail.ValueKind != JsonValueKind.String)
                {
                    return Lost(WrongKind(DataDetailSetting, dataDetail, "full, maskLiterals or metadataOnly"));
                }

                /* TryParse treats a blank word as full and any other unknown word as metadataOnly with a false return.
                   Darling runs an unknown word as metadataOnly with a warning; Lite follows its other keys and refuses to
                   start with the accepted words named, so a typo is seen at once and never hands out more than asked for. */
                if (!McpDataDetailModes.TryParse(dataDetail.GetString(), out var mode))
                {
                    return Lost(string.Format(CultureInfo.InvariantCulture,
                        "'{0}' is '{1}', which is not one of full, maskLiterals or metadataOnly",
                        DataDetailSetting, dataDetail.GetString()));
                }

                settings.DataDetail = mode;
            }

            return settings;
        }
    }

    private static McpSettings Lost(string problem) => new() { Problem = problem };

    private static string WrongKind(string key, JsonElement value, string expected) =>
        string.Format(CultureInfo.InvariantCulture, "'{0}' holds a JSON {1} where {2} belongs",
            key, value.ValueKind.ToString().ToLowerInvariant(), expected);
}
