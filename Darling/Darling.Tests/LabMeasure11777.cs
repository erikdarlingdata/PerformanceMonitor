using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Xunit;

namespace Darling.Tests;

/* LAB ONLY (#11777), removed before the ship commit. Cold calls on the kept store, variants interleaved. */
[Collection("darling-config-env")]
public sealed class LabMeasure11777
{
    private const string Rig = @"C:\GitHub\worktrees\rigs\lab11777";

    [Fact]
    public async Task Measure()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_LAB_MEASURE") == "1", "lab only");
        var ct = TestContext.Current.CancellationToken;
        using var seedDoc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(Rig, "seed.json"), ct));
        var r = seedDoc.RootElement;
        var servers = r.GetProperty("Servers").EnumerateArray()
            .Select(s => new DarlingSeededServer(s.GetProperty("ServerId").GetInt32(), s.GetProperty("ServerName").GetString()!,
                Enum.Parse<DarlingSeededServerKind>(s.GetProperty("Kind").GetString()!), s.GetProperty("Scale").GetDouble())).ToList();
        var store = r.GetProperty("ConnectionString").GetString()!;
        var end = r.GetProperty("EndUtc").GetDateTime();
        var root = Path.Combine(Path.GetTempPath(), "pm-lab-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(root);
        var variants = (Environment.GetEnvironmentVariable("PM_LAB_VARIANTS") ?? "base").Split(',', StringSplitOptions.RemoveEmptyEntries);
        var reps = int.Parse(Environment.GetEnvironmentVariable("PM_LAB_REPS") ?? "3");
        var toolNames = (Environment.GetEnvironmentVariable("PM_LAB_TOOLS") ?? "analyze_server,get_analysis_facts").Split(',', StringSplitOptions.RemoveEmptyEntries);
        var restart = "\"C:/runner/pwsh/pwsh.exe\" -NoProfile -File C:/GitHub/worktrees/rigs/lab11777/restart.ps1";
        var outFile = Path.Combine(Rig, "lab-out.txt");

        var tools = await DarlingFirstCallBudgetHarness.ListServedToolsAsync(store, Path.Combine(root, "listing"), ct);
        var facts = new DarlingFirstCallBudgetHarness.StoreFacts(store);
        await facts.LoadAsync(ct);
        var server = servers.First(x => x.Kind == DarlingSeededServerKind.Busy);
        var work = new List<(string Tool, Dictionary<string, JsonNode?> Args, List<string> Fallbacks)>();
        foreach (var name in toolNames)
        {
            var spec = tools.First(t => t.Name == name);
            var resolved = await DarlingFirstCallBudgetHarness.ResolveArgumentsAsync(spec, server, end, facts, ct);
            work.Add((name, resolved.Args, resolved.Fallbacks));
        }

        var results = new Dictionary<string, List<double>>();
        for (var rep = 0; rep < reps; rep++)
        {
            foreach (var variant in variants)
            {
                foreach (var (tool, args, fallbacks) in work)
                {
                    await DarlingFirstCallBudgetHarness.RunColdStepAsync(restart, store, ct);
                    File.AppendAllText(outFile, $"--- {variant} {tool} rep {rep}{Environment.NewLine}");
                    var row = await DarlingFirstCallBudgetHarness.RunChildAsync(tool, tool, args, fallbacks, store, root, ct, null,
                        new Dictionary<string, string> { ["PM_LAB_VARIANT"] = variant, ["PM_LAB_OUT"] = outFile });
                    File.AppendAllText(outFile, $"RESULT {variant} {tool} rep {rep} {row.Ms:0} ms {row.Status} {row.Error}{Environment.NewLine}");
                    var key = variant + " " + tool;
                    if (!results.TryGetValue(key, out var list)) results[key] = list = [];
                    list.Add(row.Ms);
                }
            }
        }

        foreach (var (key, list) in results.OrderBy(k => k.Key))
        {
            var sorted = list.OrderBy(x => x).ToList();
            File.AppendAllText(outFile, $"SUMMARY {key}: median {sorted[sorted.Count / 2]:0} min {sorted[0]:0} max {sorted[^1]:0} all {string.Join(",", list.Select(x => x.ToString("0")))}{Environment.NewLine}");
        }
    }
}
