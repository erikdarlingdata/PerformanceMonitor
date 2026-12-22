namespace PerformanceMonitor.Exporter;

/// <summary>
/// Puts a finished temp file under its final name. <c>File.Move(overwrite)</c> is the first choice, but on Windows it fails with
/// "access denied" when another process has the destination open, even a reader that allows deletes, and the uploader reads that
/// as permanent. <c>File.Replace</c> swaps the names instead of deleting the destination, so it succeeds over a reader that shares
/// delete, and a reader that does not gets an ordinary sharing-violation IOException, which is retried.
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
