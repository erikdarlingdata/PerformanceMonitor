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
var log = new RunLog();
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

Report.Write(options, log, started, fatal);
Console.WriteLine("report: " + Path.Combine(options.Out, "report.md") + " (" + log.Frames.Count + " frames)");
return log.Frames.Count > 0 && fatal is null ? 0 : 1;
