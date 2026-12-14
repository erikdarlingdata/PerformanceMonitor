namespace PerformanceMonitor.Exporter;

/// <summary>
/// Puts a finished temp file under its final name. <c>File.Move(overwrite)</c> is the first choice. On Windows it fails with
/// "access denied" whenever another process has the destination open, even a reader that allows deletes, and an access-denied
/// error reads as permanent to the uploader, so a consumer that happens to be reading the previous file fails the export for good.
/// <c>File.Replace</c> (ReplaceFile) swaps the names instead of deleting the destination, so it succeeds over a reader that
/// shares delete, and a reader that does not share delete gets an ordinary sharing-violation IOException, which is retried.
/// </summary>
internal static class AtomicFile
{
    public static void MoveOver(string tempPath, string finalPath)
    {
        try
        {
            File.Move(tempPath, finalPath, overwrite: true);
        }
        catch (Exception ex) when (OperatingSystem.IsWindows() && ex is UnauthorizedAccessException or IOException && File.Exists(finalPath))
        {
            File.Replace(tempPath, finalPath, destinationBackupFileName: null);
        }
    }
}
