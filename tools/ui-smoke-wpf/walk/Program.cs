using UiWalk;

// #10490: the WPF walk driver. Exit codes: 0 frames were saved, 1 the walk saved none or failed, 2 the command line is wrong.
Native.MakeDpiAware();

Options options;
try
{
    options = Options.Parse(args);
}
catch (Exception ex) when (ex is ArgumentException or FormatException or OverflowException)
{
    Console.Error.WriteLine("UiWalk: " + ex.Message);
    Console.Error.WriteLine();
    Console.Error.WriteLine(Options.Usage);
    return 2;
}

Directory.CreateDirectory(options.Out);
var log = new RunLog(new WalkPlan(options.Sizes.Select(s => s.Label), options.Servers));
var started = DateTime.UtcNow;
string? fatal = null;
try
{
    using var walker = new Walker(options, log);
    walker.Start();
    walker.Run();
}
catch (Exception ex)
{
    fatal = ex.GetType().Name + ": " + ex.Message.ReplaceLineEndings(" ");
    Console.Error.WriteLine("UiWalk: " + fatal);
}

var missed = log.Plan.Missed();
var notReached = WalkPlan.Describe(missed);
if (fatal is not null)
{
    if (missed.Count == 0) notReached.Clear();
    notReached.InsertRange(0, new[] { "The walk ended early (" + fatal + "), so a tab it had open can have nested tabs that are not listed.", "" });
}

Report.Write(options, log, started, fatal, notReached);
foreach (var line in notReached) Console.WriteLine(line);
var title = "UiWalk " + options.App + " at " + string.Join(" and ", options.Sizes.Select(s => s.Label));
if (missed.Count > 0 && Environment.GetEnvironmentVariable("GITHUB_ACTIONS") == "true")
    Console.WriteLine("::warning title=" + title + "::Screens " + WalkPlan.Summary(missed));
if (Environment.GetEnvironmentVariable("GITHUB_STEP_SUMMARY") is { Length: > 0 } summary)
    File.AppendAllLines(summary, new[] { "### " + title, "" }.Concat(notReached).Append(""));
Console.WriteLine("report: " + Path.Combine(options.Out, "report.md") + " (" + log.Frames.Count + " frames)");
return log.Frames.Count > 0 && fatal is null ? 0 : 1;
