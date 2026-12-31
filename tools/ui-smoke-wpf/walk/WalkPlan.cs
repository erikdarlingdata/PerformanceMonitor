using System;
using System.Collections.Generic;
using System.Linq;

namespace UiWalk;

/// <summary>The screens one server at one size has left. <see cref="Started"/> is false when its walk never began, and then
/// <see cref="Screens"/> is empty because its tabs were never read.</summary>
internal sealed record MissedPair(string Size, string Server, bool Started, IReadOnlyList<string> Screens);

/// <summary>What the walk planned and what it reached, for each size and server (#14197). A screen is a tab or a nested tab.</summary>
internal sealed class WalkPlan
{
    /// <summary>Stands for the server list of a size when no names were given and the list was not read.</summary>
    public const string EveryServer = "every server in the list";

    private const string Separator = "\u001f";

    private sealed class Pair
    {
        public List<(string Key, string Name)> Seen { get; } = new();
        public HashSet<string> Reached { get; } = new(StringComparer.Ordinal);
    }

    private readonly List<string> _sizes;
    private readonly Dictionary<string, List<string>> _servers = new(StringComparer.Ordinal);
    private readonly Dictionary<(string Size, string Server), Pair> _pairs = new();
    private Pair _current = new();

    public WalkPlan(IEnumerable<string> sizes, IReadOnlyCollection<string> servers)
    {
        _sizes = sizes.Distinct(StringComparer.Ordinal).ToList();
        foreach (var size in _sizes) _servers[size] = (servers.Count > 0 ? servers : new[] { EveryServer }).ToList();
    }

    /// <summary>The key of a tab under the tab with key <paramref name="parent"/> (empty for the top strip).</summary>
    public static string Key(string parent, string tab) => parent.Length == 0 ? tab : parent + Separator + tab;

    /// <summary>The strip keys with each repeat numbered, so two tabs of one name are two screens.</summary>
    public static List<string> Occurrences(IEnumerable<string> stripKeys)
    {
        var seen = new Dictionary<string, int>(StringComparer.Ordinal);
        return stripKeys.Select(k => (seen[k] = seen.GetValueOrDefault(k) + 1) == 1 ? k : k + "\u001e" + seen[k]).ToList();
    }

    /// <summary>Sets the servers of <paramref name="size"/> and of every later size. An empty list says nothing about the later ones.</summary>
    public void SetServers(string size, IReadOnlyCollection<string> servers)
    {
        foreach (var s in _sizes.SkipWhile(s => s != size).Take(servers.Count > 0 ? _sizes.Count : 1)) _servers[s] = servers.ToList();
    }

    public void Start(string size, string server)
    {
        _pairs[(size, server)] = _current = new Pair();
        if (!_servers[size].Contains(server)) _servers[size].Add(server);
    }

    public void See(string key, string name)
    {
        if (!_current.Seen.Any(s => s.Key == key)) _current.Seen.Add((key, name));
    }

    public void Reach(string key) => _current.Reached.Add(key);

    /// <summary>Every size and server with screens left. A tab that was not opened hides its nested tabs, so those are taken from the
    /// same server's walk at another size when there is one.</summary>
    public List<MissedPair> Missed()
    {
        var missed = new List<MissedPair>();
        foreach (var size in _sizes)
        {
            foreach (var server in _servers[size])
            {
                if (!_pairs.TryGetValue((size, server), out var pair))
                {
                    missed.Add(new MissedPair(size, server, false, Array.Empty<string>()));
                    continue;
                }

                var left = pair.Seen.Where(s => !pair.Reached.Contains(s.Key)).ToList();
                var elsewhere = _pairs.Where(p => p.Key.Server == server && p.Key.Size != size).SelectMany(p => p.Value.Seen);
                var nested = elsewhere.Where(e => left.Any(l => e.Key.StartsWith(l.Key + Separator, StringComparison.Ordinal)) && !pair.Reached.Contains(e.Key));
                if (left.Count > 0) missed.Add(new MissedPair(size, server, true, left.Concat(nested).DistinctBy(s => s.Key).Select(s => s.Name).ToList()));
            }
        }

        return missed;
    }

    /// <summary>The counts in one line, for the head of the block and the workflow warning.</summary>
    public static string Summary(IReadOnlyCollection<MissedPair> missed)
    {
        var parts = new List<string>();
        var screens = missed.Sum(m => m.Screens.Count);
        var notStarted = missed.Count(m => !m.Started);
        if (screens > 0) parts.Add("at least " + Count(screens, "planned screen"));
        if (notStarted > 0) parts.Add(Count(notStarted, "server walk") + " not started");
        return "not reached: " + string.Join(", ", parts);
    }

    /// <summary>The block for the log, the report and the job summary, as Markdown: one line when nothing is missing.</summary>
    public static List<string> Describe(IReadOnlyCollection<MissedPair> missed)
    {
        if (missed.Count == 0) return new List<string> { "Every planned screen was reached." };
        var lines = new List<string> { "Screens " + Summary(missed), "" };
        foreach (var size in missed.GroupBy(m => m.Size))
        {
            lines.Add("- " + size.Key);
            foreach (var m in size)
            {
                lines.Add("  - " + m.Server + ": " + (m.Started ? Count(m.Screens.Count, "screen") : "not started"));
                lines.AddRange(m.Screens.Select(s => "    - " + s.ReplaceLineEndings(" ")));
            }
        }

        return lines;
    }

    private static string Count(int n, string what) => n + " " + what + (n == 1 ? "" : "s");
}
