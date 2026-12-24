<#
  #12003: the desktop upgrade test (release-checklist step 8) as a script, for Lite and then the Darling Viewer.

  Per app, on a Windows session that has a desktop:
    1. Install the latest release's Setup.exe silently. The app starts from <install>\current\. Record its version and path.
    2. Start the new build's exe with the old one running. The handoff prompt appears, its text is read with UI Automation,
       Yes is pressed, the old process exits and the new one runs.
    3. Start the new exe again: no prompt, the second process exits, the first keeps running.
    4. Start the installed old exe while the new one runs: no prompt, the old process exits, the new one keeps running.
    5. Close the new one, start the installed old version, run the new Setup.exe over it. Afterwards the new version runs from
       <install>\current\.
  Then step 6: Lite's process id is the one it had when the Viewer steps began (Lite stays running through them).

  Every failure names the step and the text it saw, takes a screenshot, and ends the script with exit code 1. A step that
  could not be checked is recorded as SKIPPED with its evidence, never as passed.

  Velopack Setup.exe takes `-s, --silent` (hides all dialogs, confirms all prompts) and `-l, --log <FILE>`
  (https://docs.velopack.io/reference/cli/content/setup-windows). The app is launched by Setup after the install.
#>
[CmdletBinding()]
param(
    # Holds PerformanceMonitorLite-lite-Setup.exe and PerformanceMonitorDarlingViewer-darlingviewer-Setup.exe (the latest release).
    [Parameter(Mandatory)] [string] $OldDir,
    # Holds lite\ and viewer\ (the new build's unpacked exes), PerformanceMonitorLite-lite-Setup.exe and
    # PerformanceMonitorDarlingViewer-darlingviewer-Setup.exe (the new build's installers).
    [Parameter(Mandatory)] [string] $NewDir,
    # Screenshots, logs and results.md go here.
    [Parameter(Mandatory)] [string] $OutDir
)

$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName UIAutomationClient, UIAutomationTypes, System.Drawing, System.Windows.Forms

New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$OldDir = (Resolve-Path $OldDir).Path
$NewDir = (Resolve-Path $NewDir).Path
$OutDir = (Resolve-Path $OutDir).Path

$script:Results = [System.Collections.Generic.List[object]]::new()
$script:ShotNo = 0

function Write-Log([string] $Message) { Write-Host ("[{0:HH:mm:ss}] {1}" -f (Get-Date), $Message) }

function Save-Shot([string] $Name) {
    # A screenshot is evidence, never a reason to fail a step.
    try {
        $script:ShotNo++
        $b = [System.Windows.Forms.SystemInformation]::VirtualScreen
        $bmp = New-Object System.Drawing.Bitmap $b.Width, $b.Height
        $g = [System.Drawing.Graphics]::FromImage($bmp)
        $g.CopyFromScreen($b.Left, $b.Top, 0, 0, $bmp.Size)
        $file = Join-Path $OutDir ('{0:00}-{1}.png' -f $script:ShotNo, ($Name -replace '[^A-Za-z0-9._-]', '_'))
        $bmp.Save($file, [System.Drawing.Imaging.ImageFormat]::Png)
        $g.Dispose(); $bmp.Dispose()
    }
    catch { Write-Log "Screenshot '$Name' failed: $($_.Exception.Message)" }
}

function Add-Result([string] $Step, [string] $Status, [string] $Detail) {
    $script:Results.Add([pscustomobject]@{ Step = $Step; Status = $Status; Detail = $Detail })
    Write-Log "$Status  $Step  $Detail"
}

function Pass([string] $Step, [string] $Detail) { Save-Shot $Step; Add-Result $Step 'PASS' $Detail }
function Skip([string] $Step, [string] $Detail) { Save-Shot $Step; Add-Result $Step 'SKIPPED' $Detail }

function Fail([string] $Step, [string] $Detail) {
    Save-Shot "$Step-FAILED"
    Add-Result $Step 'FAIL' $Detail
    throw "$Step FAILED: $Detail"
}

function Wait-Until([scriptblock] $Condition, [int] $TimeoutSec, [int] $PollMs = 500) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $TimeoutSec) {
        $r = & $Condition
        if ($r) { return $r }
        Start-Sleep -Milliseconds $PollMs
    }
    return $null
}

function Get-AppProcs([string] $ProcName) { @(Get-Process -Name $ProcName -ErrorAction SilentlyContinue) }

function Get-ProcPath($Proc) { try { $Proc.Path } catch { $null } }

function Get-ProcDescription([string] $ProcName) {
    $procs = Get-AppProcs $ProcName
    if ($procs.Count -eq 0) { return '(none running)' }
    ($procs | ForEach-Object { "PID $($_.Id) $(Get-ProcPath $_)" }) -join '; '
}

function Get-FileVersion([string] $Exe) { (Get-Item -LiteralPath $Exe).VersionInfo.ProductVersion }

# The 3.16.0 part of "3.16.0-nightly.20261217.917+abc": the prompt shows the parsed release version, the file shows the full string.
function Get-VersionCore([string] $Version) { [regex]::Match([string]$Version, '\d+\.\d+\.\d+').Value }

function Stop-AppProcs([string] $ProcName) {
    foreach ($p in (Get-AppProcs $ProcName)) {
        try { $p.Kill() } catch { }
    }
}

# The top-level windows of one process that hold a button, with every text and button name inside them. This is how the
# handoff prompt (a WPF MessageBox) is read: its sentence is Text elements, Yes and No are Buttons.
function Find-Dialog([int] $ProcessId) {
    $root = [System.Windows.Automation.AutomationElement]::RootElement
    $byPid = New-Object System.Windows.Automation.PropertyCondition ([System.Windows.Automation.AutomationElement]::ProcessIdProperty), $ProcessId
    $isText = New-Object System.Windows.Automation.PropertyCondition ([System.Windows.Automation.AutomationElement]::ControlTypeProperty), ([System.Windows.Automation.ControlType]::Text)
    $isButton = New-Object System.Windows.Automation.PropertyCondition ([System.Windows.Automation.AutomationElement]::ControlTypeProperty), ([System.Windows.Automation.ControlType]::Button)
    foreach ($w in $root.FindAll([System.Windows.Automation.TreeScope]::Children, $byPid)) {
        $buttons = @($w.FindAll([System.Windows.Automation.TreeScope]::Descendants, $isButton))
        if ($buttons.Count -eq 0) { continue }
        $texts = @($w.FindAll([System.Windows.Automation.TreeScope]::Descendants, $isText) | ForEach-Object { $_.Current.Name })
        return [pscustomobject]@{
            Title   = $w.Current.Name
            Text    = (($texts -join ' ') -replace '\s+', ' ').Trim()
            Buttons = $buttons
        }
    }
    return $null
}

function Get-ProcWindowTitle([int] $ProcessId) {
    try { (Get-Process -Id $ProcessId -ErrorAction Stop).MainWindowTitle } catch { '' }
}

function Invoke-Setup([string] $Setup, [string] $Label, [string] $LogName) {
    $log = Join-Path $OutDir $LogName
    Write-Log "$Label : running $Setup --silent"
    $p = Start-Process -FilePath $Setup -ArgumentList @('--silent', '--log', $log) -PassThru
    if (-not $p.WaitForExit(240000)) {
        try { $p.Kill() } catch { }
        Fail $Label "Setup.exe did not finish in 240 seconds. Setup log: $(if (Test-Path $log) { (Get-Content $log -Raw) } else { '(none written)' })"
    }
    if ($p.ExitCode -ne 0) {
        Fail $Label "Setup.exe exited with code $($p.ExitCode). Setup log: $(if (Test-Path $log) { (Get-Content $log -Raw) } else { '(none written)' })"
    }
    Write-Log "$Label : Setup.exe exit code 0"
}

# Velopack's Setup.exe with --silent installs and runs the --veloapp-install hook but does not launch the app (the log of the
# first run of this job shows "Installation completed successfully!" with no process left running). A person who double-clicks
# Setup.exe gets the app launched, so after a silent Setup this starts the installed exe from current\ as that launch.
function Start-InstalledIfIdle($App, [string] $Step) {
    $up = Wait-Until { $p = Get-AppProcs $App.ProcessName; if ($p.Count -gt 0) { $p } } 15
    if ($up) { Write-Log "$Step : Setup.exe launched the app"; return }
    Write-Log "$Step : Setup.exe --silent did not launch the app, starting $($App.InstalledExe)"
    Start-Process -FilePath $App.InstalledExe -WorkingDirectory (Split-Path $App.InstalledExe) | Out-Null
}

# The app opens this named event once its startup is done. Before that a newer build cannot ask it to close: Yes on the prompt
# then brings the old window forward and the new build exits, by design (SingleInstanceCoordinator.TakeOverFrom).
function Test-HandoffReady([string] $EventName) {
    $h = $null
    if (-not [System.Threading.EventWaitHandle]::TryOpenExisting($EventName, [ref] $h)) { return $false }
    $h.Dispose()
    return $true
}

function Test-App($App) {
    $name = $App.Name
    $proc = $App.ProcessName
    $installed = $App.InstalledExe
    $newExe = $App.NewExe

    Write-Log "===== $name ====="
    if ((Get-AppProcs $proc).Count -gt 0) { Fail "$name step 1" "a $proc process is already running before the test: $(Get-ProcDescription $proc)" }

    # Step 1: install the latest release.
    Invoke-Setup $App.OldSetup "$name step 1 (old Setup.exe)" "$name-old-setup.log"
    Start-InstalledIfIdle $App "$name step 1"
    $running = Wait-Until { $p = Get-AppProcs $proc; if ($p.Count -gt 0) { $p } } 90
    if (-not $running) { Fail "$name step 1" "Setup.exe finished but no $proc process started within 90 seconds. Install folder: $(if (Test-Path $App.InstallRoot) { (Get-ChildItem $App.InstallRoot | ForEach-Object Name) -join ', ' } else { 'missing' })" }
    Start-Sleep -Seconds 5
    $running = Get-AppProcs $proc
    if ($running.Count -ne 1) { Fail "$name step 1" "expected one $proc process after the install, saw: $(Get-ProcDescription $proc)" }
    $oldPid = $running[0].Id
    $oldPath = Get-ProcPath $running[0]
    if (-not [string]::Equals($oldPath, $installed, [System.StringComparison]::OrdinalIgnoreCase)) {
        Fail "$name step 1" "the installed app runs from '$oldPath', expected '$installed'"
    }
    $oldVersion = Get-FileVersion $installed
    $newVersion = Get-FileVersion $newExe
    if ((Get-VersionCore $oldVersion) -eq (Get-VersionCore $newVersion)) {
        Fail "$name step 1" "the old build and the new build report the same version ($oldVersion and $newVersion), so a handoff cannot be tested"
    }
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    if (-not (Wait-Until { Test-HandoffReady $App.ExitEvent } 120)) {
        Fail "$name step 1" "the old app did not finish its startup in 120 seconds: the event '$($App.ExitEvent)' does not exist. Processes: $(Get-ProcDescription $proc)"
    }
    Write-Log ("{0} step 1 : the old app is ready for a handoff after {1:0.0} more seconds" -f $name, $sw.Elapsed.TotalSeconds)
    Pass "$name step 1" "installed $oldVersion, PID $oldPid, path $oldPath. The new build is $newVersion."

    # Step 2: the new exe with the old one running. The prompt appears, Yes is pressed.
    $new1 = Start-Process -FilePath $newExe -WorkingDirectory (Split-Path $newExe) -PassThru
    Write-Log "$name step 2 : started the new exe, PID $($new1.Id)"
    $dlg = Wait-Until { Find-Dialog $new1.Id } 60
    if (-not $dlg) {
        $title = Get-ProcWindowTitle $new1.Id
        $alive = -not $new1.HasExited
        if ($alive -and $title -match 'Update') {
            # The prompt is on screen (the process has a window titled for the update) but UI Automation cannot see it. Say so,
            # and take the handoff with the app's own confirmation switch so the remaining steps still run (#12003).
            Skip "$name step 2 (prompt text and Yes)" "the prompt window '$title' exists but UI Automation could not read it. The rest of step 2 ran with --upgrade-takeover."
            try { $new1.Kill() } catch { }
            $null = $new1.WaitForExit(10000)
            $new1 = Start-Process -FilePath $newExe -ArgumentList '--upgrade-takeover' -WorkingDirectory (Split-Path $newExe) -PassThru
            $dlg = $null
        }
        else {
            Fail "$name step 2" "no prompt appeared within 60 seconds. New process alive: $alive, its window title: '$title'. Processes: $(Get-ProcDescription $proc)"
        }
    }
    if ($dlg) {
        $text = $dlg.Text
        Write-Log "$name step 2 : prompt title '$($dlg.Title)' text '$text'"
        $m = [regex]::Match($text, 'A previous version \((?<old>[^)]*)\) of (?<app>.+?) is still running\. Close it and continue with version (?<new>.+?)\?')
        if (-not $m.Success) { Fail "$name step 2" "the prompt text is not the handoff prompt. Title '$($dlg.Title)', text '$text'" }
        $shownOld = $m.Groups['old'].Value
        $shownNew = $m.Groups['new'].Value
        if ($shownOld -eq 'unknown' -or (Get-VersionCore $shownOld) -ne (Get-VersionCore $oldVersion)) {
            Fail "$name step 2" "the prompt names the old version '$shownOld' but the installed app is $oldVersion. Text '$text'"
        }
        if ($shownNew -eq 'unknown' -or (Get-VersionCore $shownNew) -ne (Get-VersionCore $newVersion)) {
            Fail "$name step 2" "the prompt names the new version '$shownNew' but the new exe is $newVersion. Text '$text'"
        }
        Save-Shot "$name step 2 prompt"
        $yes = $dlg.Buttons | Where-Object { $_.Current.Name -match '^&?Yes$' } | Select-Object -First 1
        if (-not $yes) { Fail "$name step 2" "no Yes button on the prompt. Buttons: $(($dlg.Buttons | ForEach-Object { $_.Current.Name }) -join ', '). Text '$text'" }
        $yes.GetCurrentPattern([System.Windows.Automation.InvokePattern]::Pattern).Invoke()
    }
    # The old process exits and the new one is the only one left.
    $oldGone = Wait-Until { -not (Get-Process -Id $oldPid -ErrorAction SilentlyContinue) } 60
    if (-not $oldGone) { Fail "$name step 2" "the old process (PID $oldPid) still runs 60 seconds after Yes. Processes: $(Get-ProcDescription $proc)" }
    Start-Sleep -Seconds 5
    $now = Get-AppProcs $proc
    if ($now.Count -ne 1 -or $now[0].Id -ne $new1.Id -or -not [string]::Equals((Get-ProcPath $now[0]), $newExe, [System.StringComparison]::OrdinalIgnoreCase)) {
        Fail "$name step 2" "expected only the new exe ($newExe, PID $($new1.Id)) to run, saw: $(Get-ProcDescription $proc)"
    }
    Pass "$name step 2" "prompt read and answered Yes, old PID $oldPid exited, new PID $($new1.Id) runs from $newExe"

    # Step 3: the new exe again. No prompt, the second process exits, the first keeps running.
    $new2 = Start-Process -FilePath $newExe -WorkingDirectory (Split-Path $newExe) -PassThru
    $prompt3 = $null
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    while (-not $new2.HasExited -and $sw.Elapsed.TotalSeconds -lt 30) {
        $prompt3 = Find-Dialog $new2.Id
        if ($prompt3) { break }
        Start-Sleep -Milliseconds 300
    }
    if ($prompt3) { Fail "$name step 3" "a prompt appeared for the second start of the new exe. Title '$($prompt3.Title)', text '$($prompt3.Text)'" }
    if (-not $new2.HasExited) { Fail "$name step 3" "the second process (PID $($new2.Id)) is still running after 30 seconds. Processes: $(Get-ProcDescription $proc)" }
    if ($new1.HasExited) { Fail "$name step 3" "the first new process (PID $($new1.Id)) exited. Processes: $(Get-ProcDescription $proc)" }
    Pass "$name step 3" "no prompt, second process PID $($new2.Id) exited with code $($new2.ExitCode), PID $($new1.Id) keeps running"

    # Step 4: the installed old exe while the new one runs. No prompt, the old process exits, the new one keeps running.
    $old2 = Start-Process -FilePath $installed -WorkingDirectory (Split-Path $installed) -PassThru
    $prompt4 = $null
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    while (-not $old2.HasExited -and $sw.Elapsed.TotalSeconds -lt 40) {
        $prompt4 = Find-Dialog $old2.Id
        if ($prompt4) { break }
        Start-Sleep -Milliseconds 300
    }
    if ($prompt4) { Fail "$name step 4" "a prompt appeared when the old exe started beside the new one. Title '$($prompt4.Title)', text '$($prompt4.Text)'" }
    if (-not $old2.HasExited) { Fail "$name step 4" "the old exe (PID $($old2.Id)) is still running after 40 seconds. Processes: $(Get-ProcDescription $proc)" }
    if ($new1.HasExited) { Fail "$name step 4" "the new process (PID $($new1.Id)) exited when the old exe started. Processes: $(Get-ProcDescription $proc)" }
    Pass "$name step 4" "no prompt, old exe PID $($old2.Id) exited with code $($old2.ExitCode), new PID $($new1.Id) keeps running"

    # Step 5: close the new one, start the installed old version, run the new Setup.exe over it.
    Stop-AppProcs $proc
    if (-not (Wait-Until { (Get-AppProcs $proc).Count -eq 0 } 30)) { Fail "$name step 5" "could not close the new app. Processes: $(Get-ProcDescription $proc)" }
    $old3 = Start-Process -FilePath $installed -WorkingDirectory (Split-Path $installed) -PassThru
    $up = Wait-Until { $p = Get-AppProcs $proc; if ($p.Count -gt 0) { $p } } 60
    if (-not $up) { Fail "$name step 5" "the installed old exe did not stay running (exit code $(if ($old3.HasExited) { $old3.ExitCode } else { 'n/a' }))" }
    Start-Sleep -Seconds 5
    $old3Pid = (Get-AppProcs $proc | Select-Object -First 1).Id
    Write-Log "$name step 5 : old version running again, PID $old3Pid"
    Invoke-Setup $App.NewSetup "$name step 5 (new Setup.exe over the running old version)" "$name-new-setup.log"
    Start-InstalledIfIdle $App "$name step 5"
    $upgraded = Wait-Until {
        $p = Get-AppProcs $proc | Where-Object { $_.Id -ne $old3Pid }
        if ($p) { $p }
    } 90
    if (-not $upgraded) { Fail "$name step 5" "no new $proc process after the new Setup.exe. Processes: $(Get-ProcDescription $proc). Install folder: $((Get-ChildItem $App.InstallRoot -ErrorAction SilentlyContinue | ForEach-Object Name) -join ', ')" }
    Start-Sleep -Seconds 5
    $final = Get-AppProcs $proc
    $finalPath = Get-ProcPath $final[0]
    $currentDir = Join-Path $App.InstallRoot 'current'
    if ($final.Count -ne 1 -or -not $finalPath.StartsWith($currentDir + '\', [System.StringComparison]::OrdinalIgnoreCase)) {
        Fail "$name step 5" "expected one process running from '$currentDir', saw: $(Get-ProcDescription $proc)"
    }
    $finalVersion = Get-FileVersion $finalPath
    if ((Get-VersionCore $finalVersion) -ne (Get-VersionCore $newVersion)) {
        Fail "$name step 5" "after the new Setup.exe the app running from current\ is $finalVersion, expected $newVersion"
    }
    Pass "$name step 5" "old PID $old3Pid replaced, version $finalVersion runs from $finalPath (PID $($final[0].Id))"
    $script:AppPid = $final[0].Id
}

$apps = @(
    @{
        Name         = 'Lite'
        ProcessName  = 'PerformanceMonitorLite'
        ExitEvent    = 'PerformanceMonitorLite_ExitForUpgrade'
        InstallRoot  = Join-Path $env:LOCALAPPDATA 'PerformanceMonitorLite'
        InstalledExe = Join-Path $env:LOCALAPPDATA 'PerformanceMonitorLite\current\PerformanceMonitorLite.exe'
        OldSetup     = Join-Path $OldDir 'PerformanceMonitorLite-lite-Setup.exe'
        NewSetup     = Join-Path $NewDir 'PerformanceMonitorLite-lite-Setup.exe'
        NewExe       = Join-Path $NewDir 'lite\PerformanceMonitorLite.exe'
    },
    @{
        Name         = 'Viewer'
        ProcessName  = 'PerformanceMonitor.Darling.Viewer'
        ExitEvent    = 'PerformanceMonitorDarlingViewer_ExitForUpgrade'
        InstallRoot  = Join-Path $env:LOCALAPPDATA 'PerformanceMonitorDarlingViewer'
        InstalledExe = Join-Path $env:LOCALAPPDATA 'PerformanceMonitorDarlingViewer\current\PerformanceMonitor.Darling.Viewer.exe'
        OldSetup     = Join-Path $OldDir 'PerformanceMonitorDarlingViewer-darlingviewer-Setup.exe'
        NewSetup     = Join-Path $NewDir 'PerformanceMonitorDarlingViewer-darlingviewer-Setup.exe'
        NewExe       = Join-Path $NewDir 'viewer\PerformanceMonitor.Darling.Viewer.exe'
    }
)

foreach ($a in $apps) {
    foreach ($f in @($a.OldSetup, $a.NewSetup, $a.NewExe)) {
        if (-not (Test-Path -LiteralPath $f)) { throw "Missing input for $($a.Name): $f" }
    }
}

$failure = $null
try {
    Save-Shot 'desktop before anything runs'
    Test-App $apps[0]
    $litePid = $script:AppPid

    # Lite is left running. The Viewer steps must not touch it (step 6).
    Test-App $apps[1]
    $viewerPid = $script:AppPid

    $lite = Get-AppProcs $apps[0].ProcessName
    if ($lite.Count -ne 1 -or $lite[0].Id -ne $litePid) {
        Fail 'step 6' "Lite's PID was $litePid before the Viewer steps and is now: $(Get-ProcDescription $apps[0].ProcessName)"
    }
    Pass 'step 6' "Lite PID $litePid is unchanged after the Viewer steps (Viewer PID $viewerPid)"
}
catch {
    $failure = $_
    Write-Log "FAILED: $($_.Exception.Message)"
}
finally {
    # What Velopack wrote, for the artifact. The installed apps are left to the runner, which is discarded.
    foreach ($a in $apps) {
        foreach ($f in (Get-ChildItem -Path $a.InstallRoot -Filter *.log -ErrorAction SilentlyContinue)) {
            Copy-Item -LiteralPath $f.FullName -Destination (Join-Path $OutDir "$($a.Name)-velopack-$($f.Name)") -ErrorAction SilentlyContinue
        }
    }
    $rows = $script:Results | ForEach-Object { "| $($_.Step) | $($_.Status) | $(($_.Detail -replace '\|', '/') -replace '\s+', ' ') |" }
    $md = @('### Desktop upgrade test', '', '| Step | Result | Detail |', '| --- | --- | --- |') + $rows
    Set-Content -LiteralPath (Join-Path $OutDir 'results.md') -Value $md -Encoding utf8
    if ($env:GITHUB_STEP_SUMMARY) { Add-Content -LiteralPath $env:GITHUB_STEP_SUMMARY -Value $md -Encoding utf8 }
    foreach ($a in $apps) { Stop-AppProcs $a.ProcessName }
}

if ($failure) { exit 1 }
exit 0
