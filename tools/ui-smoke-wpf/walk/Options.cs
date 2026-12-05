namespace UiWalk;

/// <summary>One requested window size: maximized, or a width and height in pixels.</summary>
internal sealed record SizeRequest(string Label, bool Maximized, int Width, int Height);

/// <summary>The command line (#10490). Everything the tool needs comes from here, so it runs on a machine with no SDK and no repo.</summary>
internal sealed class Options
{
    public string App { get; private set; } = "";
    public string? Exe { get; private set; }
    public string ExeArgs { get; private set; } = "";
    public int? AttachPid { get; private set; }
    public string Out { get; private set; } = "";
    public List<SizeRequest> Sizes { get; private set; } = new();
    public List<string> Servers { get; private set; } = new();
    public int MaxServers { get; private set; } = int.MaxValue;
    public List<string> TabFilters { get; private set; } = new();
    public int SettleMs { get; private set; } = 800;
    public int MaxMinutes { get; private set; }

    public const string Usage = """
        UiWalk: screenshots every tab of the Darling viewer or Lite at full size. It only looks: it selects tabs and list rows
        and scrolls, and writes only to --out.

        usage: UiWalk --app viewer|lite (--exe <path> [--args "<passed to the app>"] | --attach <pid>) --out <dir> [options]

          --app viewer|lite     which app is walked (required)
          --exe <path>          start this exe; it is closed when the walk ends
          --args "<text>"       the command line passed through to the exe
          --attach <pid>        walk an app that is already running; it is left running
          --out <dir>           the only folder the tool writes to (required)
          --sizes <list>        comma list of max or WxH, default max,1280x800
          --servers <list>      comma list of server names (exact, then partial match), default every server in the list
          --max-servers <N>     walk at most N servers
          --tabs <list>         comma list of substrings; only tab paths ("Queries > Top Queries by Duration") holding one are captured
          --settle-ms <N>       pause between layout reads, default 800
          --max-minutes <N>     stop cleanly after N minutes and say so in the report, default no limit
        """;

    public static Options Parse(string[] args)
    {
        var o = new Options();
        string? sizes = null;
        for (var i = 0; i < args.Length; i++)
        {
            var key = args[i];
            string Next() => i + 1 < args.Length ? args[++i] : throw new ArgumentException(key + " needs a value");
            switch (key.ToLowerInvariant())
            {
                case "--app": o.App = Next().ToLowerInvariant(); break;
                case "--exe": o.Exe = Next(); break;
                case "--args": o.ExeArgs = Next(); break;
                case "--attach": o.AttachPid = int.Parse(Next()); break;
                case "--out": o.Out = Next(); break;
                case "--sizes": sizes = Next(); break;
                case "--servers": o.Servers = Split(Next()); break;
                case "--max-servers": o.MaxServers = int.Parse(Next()); break;
                case "--tabs": o.TabFilters = Split(Next()); break;
                case "--settle-ms": o.SettleMs = int.Parse(Next()); break;
                case "--max-minutes": o.MaxMinutes = int.Parse(Next()); break;
                default: throw new ArgumentException("unknown option " + key);
            }
        }

        if (o.App is not ("viewer" or "lite")) throw new ArgumentException("--app must be viewer or lite");
        if (o.Exe is null == o.AttachPid is null) throw new ArgumentException("give exactly one of --exe and --attach");
        if (o.Exe is not null && !File.Exists(o.Exe)) throw new ArgumentException("--exe " + o.Exe + " does not exist");
        if (string.IsNullOrWhiteSpace(o.Out)) throw new ArgumentException("--out is required");
        if (o.MaxServers < 1) throw new ArgumentException("--max-servers must be 1 or more");
        if (o.SettleMs < 50) throw new ArgumentException("--settle-ms must be 50 or more");
        o.Out = Path.GetFullPath(o.Out);
        if (o.Exe is not null) o.Exe = Path.GetFullPath(o.Exe);
        o.Sizes = ParseSizes(sizes ?? "max,1280x800");
        return o;
    }

    private static List<string> Split(string s) =>
        s.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).ToList();

    private static List<SizeRequest> ParseSizes(string s)
    {
        var list = new List<SizeRequest>();
        foreach (var part in Split(s))
        {
            if (part.Equals("max", StringComparison.OrdinalIgnoreCase))
            {
                list.Add(new SizeRequest("max", true, 0, 0));
                continue;
            }

            var xy = part.ToLowerInvariant().Split('x');
            if (xy.Length != 2 || !int.TryParse(xy[0], out var w) || !int.TryParse(xy[1], out var h) || w < 400 || h < 300)
                throw new ArgumentException("--sizes entry '" + part + "' is not max or WxH (at least 400x300)");
            list.Add(new SizeRequest(w + "x" + h, false, w, h));
        }

        if (list.Count == 0) throw new ArgumentException("--sizes lists no size");
        return list;
    }
}
