/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// What the tenant issued for one device-code sign-in, reduced to the two values a user acts on.
/// <para>Not the driver's <c>DeviceCodeResult</c>: the rest of the app has no reference to
/// <c>Microsoft.Identity.Client</c>, and that type carries <c>DeviceCode</c>, the <b>secret</b> half of the exchange,
/// which must not reach a window, log line or crash dump. <c>ExpiresOn</c> is when the TENANT stops accepting the code,
/// not the user's deadline (the driver gives up after three minutes, see
/// <see cref="PerformanceMonitor.Common.AuthenticationTypes.EntraDeviceCode"/>, while tenants typically issue fifteen),
/// so showing it would be the wrong number.</para>
/// </summary>
/// <param name="UserCode">The short code the user types into the browser.</param>
/// <param name="VerificationUrl">The page to type it into.</param>
public sealed record EntraDeviceCodeChallenge(string UserCode, string VerificationUrl);

/// <summary>
/// Which way attribution degraded on one attribution, or <see cref="None"/> when neither did.
/// <para>Returned, not just logged, because the prompt cannot carry it and <see cref="AppLogger"/> is static with no sink
/// a test can assert on. Reporting the DECISION makes an inverted condition a red test.</para>
/// <para>Not <c>Claim</c>'s <c>unowned</c>, which answers whether the prompt's Cancel completes a waiting
/// <c>OpenAsync</c>. An unowned prompt is usually <see cref="None"/>: a background read with no sign-in waiting, or a
/// stray code for a sign-in that already holds its own.</para>
/// </summary>
internal enum EntraDeviceCodeDegradation
{
    /// <summary>
    /// Attribution did not degrade. Either the challenge took the waiting sign-in's slot, or it had
    /// nothing to take: no sign-in was waiting, or the one waiting already held its own code.
    /// </summary>
    None,

    /// <summary>
    /// No acquisition identity reached the callback, so the challenge was shown unnamed. Every acquisition through Lite's
    /// provider records one, so the driver refused that provider at startup or the execution context does not reach the
    /// callback.
    /// </summary>
    NoAcquisitionIdentity,

    /// <summary>
    /// A challenge naming one server arrived while a sign-in to a different one was still waiting for its own code. It is
    /// shown as its own named prompt, and the waiting caller loses its early return because its prompt's Cancel is not
    /// the one on screen.
    /// </summary>
    SignInStillAwaitingItsOwnCode,
}

/// <summary>
/// One in-flight device-code sign-in: the rendezvous between the driver's callback, the window that shows the code, and
/// the connection attempt that can be cancelled. One object because all three need the same identity, see
/// <see cref="EntraDeviceCodeAuth.Begin"/>.
/// </summary>
public sealed class EntraDeviceCodeAttempt : IDisposable
{
    private readonly CancellationTokenSource _cancellation = new();
    private EntraDeviceCodeChallenge? _challenge;
    private int _finished;

    /// <summary>
    /// Pass this to <c>SqlConnection.OpenAsync</c>. Cancelling it completes the caller's <c>OpenAsync</c> as cancelled and
    /// frees the UI thread.
    /// <para>It does <b>not</b> stop the driver's poll loop: SqlClient gives MSAL a <c>CancellationTokenSource</c> of its
    /// own making (<c>Extensions.Azure</c> 7.0.2, <c>:687-689</c>), so the abandoned acquisition polls until the user
    /// completes it or its three minutes run out. A user who cancels and then finishes the sign-in in the browser mints a
    /// token nothing collects, and the next attempt in the process may complete silently from MSAL's cache.</para>
    /// </summary>
    public CancellationToken Token => _cancellation.Token;

    /// <summary>
    /// The code and URL once the tenant has issued them, or <c>null</c> before that (the first second or so) or
    /// permanently when the attempt failed before reaching the tenant.
    /// </summary>
    public EntraDeviceCodeChallenge? Challenge => Volatile.Read(ref _challenge);

    /// <summary>
    /// The server this attempt is signing in to, for the prompt to name, or <c>null</c> when nothing names it. Two prompts
    /// can be on screen at once (a user's sign-in and a background read), and two anonymous windows holding different
    /// codes is a trap.
    /// <para>Every value comes from a token acquisition. On an attempt <see cref="EntraDeviceCodeAuth.Begin"/> created it
    /// is read off that caller's builder, and a challenge reaches it only when the producing acquisition names the same
    /// target (see <c>Claim</c>). On an attempt the driver's callback created it is that acquisition's own server and
    /// database. So it never names a server other than the one the code beside it signs in to.</para>
    /// </summary>
    public string? Target { get; internal set; }

    /// <summary>
    /// Publishes the tenant's challenge onto this attempt, once. Returns false if one is already published, and the caller
    /// must NOT assume the new one belongs here.
    /// <para>The second, weaker test a challenge passes to take this slot. The driver invokes its callback once per
    /// acquisition, so a challenge arriving while one is published cannot belong to the publisher. It cannot tell whether
    /// a challenge came from THIS attempt's connection, because an empty slot looks the same for the owner's code and an
    /// unrelated connection's. <c>Claim</c> settles that first, off the identity of the acquisition.</para>
    /// <para>Atomic, because two connections' callbacks can arrive on different threads at once.</para>
    /// </summary>
    internal bool TryPublish(EntraDeviceCodeChallenge challenge) =>
        Interlocked.CompareExchange(ref _challenge, challenge, null) is null;

    /// <summary>
    /// Raised exactly once, when the connection attempt ends for any reason — success, failure or
    /// cancellation. The window showing the code closes on this; nothing else subscribes.
    /// </summary>
    public event Action? Finished;

    /// <summary>Cancels the connection attempt. Safe to call after it has already ended.</summary>
    public void Cancel()
    {
        try
        {
            _cancellation.Cancel();
        }
        catch (ObjectDisposedException)
        {
            /* The attempt already ended and disposed its source. Cancelling a finished attempt is
               what the window's Cancel button does when the connection completed a moment earlier,
               so it is an ordinary race and not a fault. */
        }
    }

    /// <summary>
    /// Ends the attempt: gives up the slot the driver's callback publishes into, raises <see cref="Finished"/> once so the
    /// window closes, then releases the token source.
    /// <para>The slot has to be released: a disposed attempt left in it would receive the next device-code challenge,
    /// whose window never closes (<see cref="Finished"/> already fired) and whose Cancel does nothing. Released
    /// conditionally, so an attempt already displaced by a newer one does not take the newer one's slot.</para>
    /// </summary>
    public void Dispose()
    {
        EntraDeviceCodeAuth.Release(this);

        if (Interlocked.Exchange(ref _finished, 1) == 0)
        {
            Finished?.Invoke();
        }

        _cancellation.Dispose();
    }
}

/// <summary>
/// The device-code provider Lite installs with the driver: the driver's own
/// <see cref="ActiveDirectoryAuthenticationProvider"/> with the identity of each token acquisition recorded around it, so
/// the callback that acquisition triggers knows which connection it is for.
/// <para>The callback cannot be told, but the frame above it can. <c>DeviceCodeResult</c> names no SQL connection, and
/// SqlClient invokes the callback with that result alone (<c>Extensions.Azure</c> 7.0.2 and 7.0.3,
/// <c>AcquireTokenInteractiveDeviceFlowAsync</c>). A <see cref="SqlAuthenticationProvider"/> is handed
/// <see cref="SqlAuthenticationParameters"/> naming the server, database and connection id on every acquisition.</para>
/// <para>Carried on an async-local. MSAL awaits the callback directly inside the request the provider started
/// (<c>DeviceCodeRequest.ExecuteAsync</c>, <c>Microsoft.Identity.Client</c> 4.84.2) and neither assembly suppresses
/// execution-context flow, so a value written here is in scope in the callback. <c>ConfigureAwait(false)</c> governs the
/// synchronization context, not the execution context.</para>
/// <para>A wrapper because the driver's provider is sealed. <see cref="IsSupported"/> answers from the inner provider,
/// not a literal, because <c>SqlAuthenticationProviderManager.SetProvider</c> rejects a provider that says no
/// (<c>Microsoft.Data.SqlClient</c> 7.0.2 and 7.0.3) and the mode would be silently dead.</para>
/// </summary>
internal sealed class EntraDeviceCodeProvider : SqlAuthenticationProvider
{
    private readonly ActiveDirectoryAuthenticationProvider _inner;

    /// <summary>Wraps the driver's provider, which must already carry the device-code callback.</summary>
    internal EntraDeviceCodeProvider(ActiveDirectoryAuthenticationProvider inner)
    {
        ArgumentNullException.ThrowIfNull(inner);
        _inner = inner;
    }

    /// <summary>The inner provider's answer, never a literal — see the remarks on this type.</summary>
    public override bool IsSupported(SqlAuthenticationMethod authenticationMethod) =>
        _inner.IsSupported(authenticationMethod);

    /// <inheritdoc/>
    public override void BeforeLoad(SqlAuthenticationMethod authenticationMethod) =>
        _inner.BeforeLoad(authenticationMethod);

    /// <inheritdoc/>
    public override void BeforeUnload(SqlAuthenticationMethod authenticationMethod) =>
        _inner.BeforeUnload(authenticationMethod);

    /// <summary>
    /// Records who this acquisition is for, then runs it. Awaited inside the scope, not returned as the inner task,
    /// because the callback fires partway through the task and the scope must still be open.
    /// </summary>
    public override async Task<SqlAuthenticationToken> AcquireTokenAsync(
        SqlAuthenticationParameters parameters)
    {
        ArgumentNullException.ThrowIfNull(parameters);

        using var acquisition = EntraDeviceCodeAuth.EnterAcquisition(
            EntraDeviceCodeAuth.DescribeTarget(parameters.ServerName, parameters.DatabaseName));

        return await _inner.AcquireTokenAsync(parameters).ConfigureAwait(false);
    }
}

/// <summary>
/// Makes <c>Authentication=ActiveDirectoryDeviceCodeFlow</c> usable from a GUI by giving the driver somewhere to put the
/// code.
/// <para>This mode has a human step in the middle: the driver calls back with a code and a URL and then polls, so a mode
/// with no callback installed waits three minutes for a code nobody was shown. The driver's default callback is
/// <c>Console.WriteLine(result.Message)</c> (<c>Extensions.Azure</c> 7.0.2, <c>ActiveDirectoryAuthenticationProvider.cs:698-703</c>),
/// which writes to nowhere in a WPF process.</para>
/// <para>Registration is process-wide, like <see cref="EntraInteractiveAuth"/>: <see cref="SqlAuthenticationProvider.SetProvider"/>
/// installs against the authentication METHOD, so one call at startup covers the Add/Edit dialog's Test Connection and
/// the Manage Servers check.</para>
/// </summary>
public static class EntraDeviceCodeAuth
{
    /// <summary>The <c>AppLogger</c> source column for this type's lines.</summary>
    internal const string LogSource = "EntraDeviceCode";

    /// <summary>
    /// How long the driver waits for the user, plus slack: <c>CancelAfter(TimeSpan.FromMinutes(3))</c> in
    /// <c>AcquireTokenInteractiveDeviceFlowAsync</c> (<c>Microsoft.Data.SqlClient.Extensions.Azure</c> 7.0.2, <c>:688</c>).
    /// A copy of a driver value, used only to bound how long an unowned prompt window stays on screen, so a driver change
    /// costs a window that closes slightly early or late, not a failed connection.
    /// </summary>
    internal static readonly TimeSpan UnownedPromptLifetime =
        TimeSpan.FromMinutes(3) + TimeSpan.FromSeconds(10);

    private static readonly object Gate = new();
    private static bool _registered;
    private static Action<EntraDeviceCodeAttempt>? _present;

    /* The attempt a waiting caller's challenge publishes into, and whose token that caller's
       prompt cancels. ONE slot, because what it holds is a rendezvous with a caller that is
       awaiting an OpenAsync, and widening it to a map keyed on the acquisition identity
       EntraDeviceCodeProvider records would still collide on the one pair a single slot already
       refuses: two sign-ins to the same server produce the same identity.

       The slot is CLAIMED, not overwritten, and that is a correctness requirement rather than
       tidiness. Three sites call Begin - the Add/Edit dialog's connection test, ServerManager's
       connectivity check, and RemoteCollectorService's collector connections - and the third runs on
       a timer, independent of dialog state. RemoteCollectorService's own interactive-auth semaphore
       serializes collectors against each other and nothing else, so a collection cycle and a user
       pressing Test genuinely can overlap.

       Overwriting the slot in that overlap is the worst available outcome: the EARLIER attempt's
       code is published onto the LATER attempt's window, so the user reads a code for one server and
       types it into a browser, completing a sign-in for a different one, while the connection they
       were watching fails three minutes later for no visible reason. Refusing the second claim
       replaces that with an immediate, named failure. */
    private static EntraDeviceCodeAttempt? s_current;

    /// <summary>
    /// Registers the device-code provider, routing the driver's callback to <paramref name="present"/>.
    /// </summary>
    /// <param name="present">
    /// Shows the code to the user. Invoked on the driver's token-acquisition thread, never the UI thread, so a WPF
    /// implementation must marshal. It must return promptly: the driver awaits it before polling for the token.
    /// </param>
    /// <returns>True if this call registered the provider, false if already registered.</returns>
    public static bool Register(Action<EntraDeviceCodeAttempt> present)
    {
        ArgumentNullException.ThrowIfNull(present);

        lock (Gate)
        {
            if (_registered)
            {
                return false;
            }

            _present = present;

            var driverProvider = new ActiveDirectoryAuthenticationProvider();
            driverProvider.SetDeviceCodeFlowCallback(OnDeviceCodeIssued);

            /* Wrapped, so every acquisition the driver runs for this method records whose it is
               before the callback it triggers asks - see EntraDeviceCodeProvider. */
            var provider = new EntraDeviceCodeProvider(driverProvider);

            /* Checked, not called and forgotten. SetProvider REFUSES a provider whose IsSupported
               says no for the method (SqlAuthenticationProviderManager.SetProvider,
               Microsoft.Data.SqlClient 7.0.2 and 7.0.3), and a refusal leaves the driver's own
               callback installed - which writes the code to a console a WPF process does not have.
               That is the whole feature dead with nothing on screen and nothing in the log. */
            if (!SqlAuthenticationProvider.SetProvider(
                    SqlAuthenticationMethod.ActiveDirectoryDeviceCodeFlow, provider))
            {
                AppLogger.Error(
                    LogSource,
                    "The driver refused Lite's device-code provider, so no device-code sign-in can "
                        + "display a code. Servers using Azure device-code authentication will fail "
                        + "to connect after the driver's three-minute wait.");
            }

            _registered = true;
            return true;
        }
    }

    /// <summary>
    /// An attempt for a connection about to be opened with
    /// <see cref="SqlAuthenticationMethod.ActiveDirectoryDeviceCodeFlow"/> (what
    /// <see cref="PerformanceMonitor.Common.AuthenticationTypes.EntraDeviceCode"/> maps to), or <c>null</c> for every
    /// other mode.
    /// <para>Keyed off the BUILDER, as <c>EntraCredentialSelectionLog.Begin</c> explains: it is the keyword the driver
    /// acts on, so the gate cannot disagree with the connection string.</para>
    /// <para><b>ONE attempt may be in flight at a time, and this method ENFORCES it.</b> A second overlapping call throws
    /// <see cref="InvalidOperationException"/> with <see cref="ConcurrentSignInMessage"/>. The acquisition's server and
    /// database separate sign-ins to DIFFERENT servers, but two to the same server describe identically and there is one
    /// slot, so a second claim could publish the EARLIER attempt's code onto the LATER attempt's window: the user
    /// completes a sign-in for another's server while the watched connection fails three minutes later for no visible
    /// reason.</para>
    /// <para>The overlap is reachable. Three sites call this (the Add/Edit dialog's connection test,
    /// <c>ServerManager.CheckConnectionAsync</c> and <c>RemoteCollectorService.CreateConnectionAsync</c>) and the third
    /// runs on a collection timer. The collector's interactive-auth semaphore holds nothing the UI paths take, and dialog
    /// modality does not cover it.</para>
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A device-code sign-in is already in flight. The dialog shows the message, and a collector logs it and tries again
    /// next cycle.
    /// </exception>
    public static EntraDeviceCodeAttempt? Begin(SqlConnectionStringBuilder? builder)
    {
        if (builder?.Authentication != SqlAuthenticationMethod.ActiveDirectoryDeviceCodeFlow)
        {
            return null;
        }

        /* The target, so a prompt can name the server it belongs to. Read off the builder rather
           than passed in, for the same reason the mode gate is: the builder is what the connection
           will actually use, so the label cannot disagree with the connection. */
        var attempt = new EntraDeviceCodeAttempt { Target = DescribeTarget(builder) };

        /* CompareExchange, so the claim is atomic and the loser knows it lost. Exchange would hand
           the slot over and leave the previous holder's callback publishing onto this attempt. */
        var holder = Interlocked.CompareExchange(ref s_current, attempt, null);

        if (holder is not null)
        {
            attempt.Dispose();

            AppLogger.Warn(
                LogSource,
                "A device-code sign-in was requested while one was already in flight, and was "
                    + "refused. There is one slot for a sign-in a caller is waiting on, and two "
                    + "sign-ins to the same server describe identically, so the first one's code "
                    + "could be shown on the second one's window.");

            throw new InvalidOperationException(ConcurrentSignInMessage);
        }

        return attempt;
    }

    /// <summary>
    /// What the user is told when a second device-code sign-in is requested while one is in flight. Names the remedy in
    /// their hands: finish the sign-in on screen or close its window.
    /// </summary>
    public const string ConcurrentSignInMessage =
        "A device code sign-in is already in progress. Finish it in your browser, or close the code "
            + "window to cancel it, and then try again. Only one device code sign-in can run at a "
            + "time because two sign-ins to the same server cannot be told apart.";

    /// <summary>
    /// Whether an attempt currently owns the slot the driver's callback publishes into. Internal so a test can assert it:
    /// a disposed attempt still owning the slot has no other observable consequence until the next device-code connection
    /// arrives.
    /// </summary>
    internal static bool SignInInFlight => Volatile.Read(ref s_current) is not null;

    /* The identity of the token acquisition running on this async flow, or null outside one. Set
       by EntraDeviceCodeProvider, read by the driver's callback; async-local because that is the
       only thing the two share - the callback is handed a DeviceCodeResult and nothing else, and
       it runs inside the acquisition the provider started. */
    private static readonly AsyncLocal<string?> s_acquisitionTarget = new();

    /// <summary>
    /// What the acquisition on this async flow is signing in to, or <c>null</c> outside one (any caller that is not the
    /// driver asking for a token, or a broken execution-context flow). Both are handled the safe way: an unidentified
    /// challenge is presented unnamed rather than borrowing a name. See <c>Claim</c>.
    /// </summary>
    internal static string? CurrentAcquisitionTarget => s_acquisitionTarget.Value;

    /// <summary>
    /// Marks this async flow as running a token acquisition for <paramref name="target"/> until the
    /// returned scope is disposed.
    /// </summary>
    internal static AcquisitionScope EnterAcquisition(string? target) => new(target);

    /// <summary>
    /// The lifetime of one acquisition's identity. Restores the previous value rather than clearing
    /// it, so a nested acquisition cannot end by declaring its parent's flow to be outside one.
    /// </summary>
    internal readonly struct AcquisitionScope : IDisposable
    {
        private readonly string? _previous;

        internal AcquisitionScope(string? target)
        {
            _previous = s_acquisitionTarget.Value;
            s_acquisitionTarget.Value = target;
        }

        /// <inheritdoc/>
        public void Dispose() => s_acquisitionTarget.Value = _previous;
    }

    /// <summary>
    /// Decides which attempt a challenge belongs to and returns the attempt whose window will show it.
    /// <paramref name="unowned"/> is true when the challenge did not take a waiting caller's slot, and the returned attempt
    /// is then a fresh one with a bounded lifetime and nothing awaiting its token.
    /// <para>Two tests, in this order: a challenge takes the waiting attempt's slot only when the acquisition that
    /// produced it names that attempt's own target, and then only when the slot is still empty. "Is the slot empty" alone
    /// is true both of an attempt whose own code just arrived AND of an attempt still waiting while another connection's
    /// code arrives first, which would name a user's server beside a different connection's code.</para>
    /// <para>A failed first test costs a prompt its early return, never its label. An unvouched challenge is shown on its
    /// own attempt named from its own acquisition, and the prompt's Cancel does not complete a waiting
    /// <c>OpenAsync</c>, so a caller who gives up waits out the driver's three minutes. A slow prompt is recoverable and a
    /// confidently mislabelled one is not.</para>
    /// <para>Both degradations (no acquisition identity, and an acquisition naming a different server than the waiting
    /// sign-in) are classified here off the same read the decision used and reported through
    /// <paramref name="degradation"/>, so the warning's condition and the returned value cannot drift.</para>
    /// <para>The identity does NOT separate two acquisitions for the SAME server: an unwrapped read can take that
    /// sign-in's slot. Both prompts then name that server and both codes are its, so nobody is pointed at another server,
    /// but the Cancel of the user's own attempt can sit on the other prompt. Separating them needs the connection id,
    /// which <see cref="Begin"/> cannot know because it runs before the connection exists.</para>
    /// </summary>
    /// <param name="challenge">The code and URL the tenant issued.</param>
    /// <param name="acquiredTarget">
    /// What the acquisition that produced <paramref name="challenge"/> is signing in to, or <c>null</c> when no identity
    /// reached the callback.
    /// </param>
    /// <param name="unowned">
    /// True when the challenge did not take a waiting caller's slot, so cancelling its prompt completes no
    /// <c>OpenAsync</c>.
    /// </param>
    /// <param name="degradation">
    /// Which way attribution degraded, or <see cref="EntraDeviceCodeDegradation.None"/>. The same classification
    /// <see cref="DescribeDegradation"/> is handed to pick the warning.
    /// </param>
    internal static EntraDeviceCodeAttempt Claim(
        EntraDeviceCodeChallenge challenge,
        string? acquiredTarget,
        out bool unowned,
        out EntraDeviceCodeDegradation degradation)
    {
        ArgumentNullException.ThrowIfNull(challenge);

        var owner = Volatile.Read(ref s_current);

        var vouched =
            owner is not null
            && acquiredTarget is not null
            && string.Equals(owner.Target, acquiredTarget, StringComparison.OrdinalIgnoreCase);

        if (vouched && owner!.TryPublish(challenge))
        {
            unowned = false;
            degradation = EntraDeviceCodeDegradation.None;
            return owner;
        }

        unowned = true;

        /* The two ways attribution degrades, classified here rather than by the caller because they
           are facts about the state THIS decision was made on. A caller re-reading the slot
           afterwards would be describing a later instant, and a diagnostic that names the wrong
           instant is worse than none. Neither degradation is visible in the prompt: a prompt that is
           merely unnamed, or merely slow to cancel, looks like a prompt - so the classification is
           RETURNED as well as logged, because a log line is the one diagnostic nothing here can
           assert on. */
        degradation =
            acquiredTarget is null
                ? EntraDeviceCodeDegradation.NoAcquisitionIdentity
                : owner is { Challenge: null }
                    ? EntraDeviceCodeDegradation.SignInStillAwaitingItsOwnCode
                    : EntraDeviceCodeDegradation.None;

        /* The operator's half, selected BY the classification above rather than by asking the state
           again, and built in a function a test can call rather than inline at the branch. Which
           message each degradation gets is asserted; no word of it is. An inline message can be
           swapped with its sibling, and an operator sent to the wrong remedy, with nothing to go
           red - the classification is what the tests read, and it is computed before either
           message exists. Nothing operator-facing is spelled in THIS method, which is pinned too,
           because a copy written here would be a message no test can reach. */
        if (DescribeDegradation(degradation, acquiredTarget, owner?.Target) is { } warning)
        {
            AppLogger.Warn(LogSource, warning);
        }

        /* Named from the acquisition rather than left anonymous: this is the only name anything has
           for this code, and it is the right one. */
        var orphan = new EntraDeviceCodeAttempt { Target = acquiredTarget };
        orphan.TryPublish(challenge);

        /* Bounded, so the window cannot outlive the sign-in it describes: nothing else will dispose
           an attempt nobody owns, and a prompt left on screen after the driver gave up is a code
           that no longer works. */
        _ = Task.Delay(UnownedPromptLifetime).ContinueWith(
            _ => orphan.Dispose(),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return orphan;
    }

    /// <summary>
    /// What an operator is told about one degraded attribution, or <c>null</c> for
    /// <see cref="EntraDeviceCodeDegradation.None"/>.
    /// <para>A function so the ASSOCIATION is assertable (#3433): <see cref="AppLogger"/> has no sink to capture, and two
    /// messages inline at the branch could be swapped, inverted or deleted with the suite green. Each message ends in a
    /// different remedy, so the wrong one sends an operator to the wrong place.</para>
    /// <para>No word of either message is pinned, since an improvement to wording would fail the test. What is pinned is
    /// what each NAMES: the missing-identity one names no server (a name invented here is the mislabelling this file
    /// exists to prevent), and the waiting-sign-in one names both, which code arrived and which sign-in it did not
    /// serve.</para>
    /// </summary>
    /// <param name="degradation">Which way attribution degraded, as <see cref="Claim"/> classified it.</param>
    /// <param name="acquiredTarget">
    /// What the acquisition that produced the challenge is signing in to, or <c>null</c> when no identity reached the
    /// callback.
    /// </param>
    /// <param name="waitingTarget">
    /// What the sign-in holding the rendezvous slot is signing in to, or <c>null</c> when no sign-in holds it.
    /// </param>
    internal static string? DescribeDegradation(
        EntraDeviceCodeDegradation degradation,
        string? acquiredTarget,
        string? waitingTarget) =>
        degradation switch
        {
            EntraDeviceCodeDegradation.NoAcquisitionIdentity =>
                "A device code arrived with no acquisition identity, so it was shown unnamed. Every "
                    + "acquisition that runs through Lite's own provider records one, so this means "
                    + "either the driver refused that provider at startup or the execution context "
                    + "no longer reaches the callback.",
            EntraDeviceCodeDegradation.SignInStillAwaitingItsOwnCode =>
                $"A device code for {acquiredTarget} arrived while a sign-in to {waitingTarget} was "
                    + "still waiting for its own code, so it was shown as its own prompt. A code "
                    + "takes a waiting sign-in's slot only when the acquisition that produced it "
                    + "names that sign-in's own server.",
            _ => null,
        };

    /// <summary>Gives up the slot, but only if <paramref name="attempt"/> still holds it.</summary>
    internal static void Release(EntraDeviceCodeAttempt attempt) =>
        Interlocked.CompareExchange(ref s_current, null, attempt);

    /// <summary>
    /// How a prompt names the server it is signing in to: the data source, plus the database when one is named. Never
    /// credentials: it reads two non-secret keywords by name rather than rendering the string.
    /// </summary>
    internal static string? DescribeTarget(SqlConnectionStringBuilder builder) =>
        DescribeTarget(builder.DataSource, builder.InitialCatalog);

    /// <summary>
    /// The same name, built from the two values the driver hands an authentication provider.
    /// <para>One implementation because the two callers' results are COMPARED: <see cref="Begin"/> describes the builder
    /// and <c>EntraDeviceCodeProvider</c> the acquisition, and a challenge takes a waiting slot only when the strings
    /// agree.</para>
    /// <para>The comparison holds because SqlClient builds its <see cref="SqlAuthenticationParameters"/> from
    /// <c>ConnectionOptions.DataSource</c> and <c>InitialCatalog</c> with only a length check
    /// (<c>Microsoft.Data.SqlClient</c> 7.0.2 and 7.0.3). A driver that normalised them, or a failover that re-resolved
    /// the data source mid-login, would make them disagree, costing a prompt its early return and not its label, as
    /// <c>Claim</c> describes.</para>
    /// </summary>
    internal static string? DescribeTarget(string? server, string? database)
    {
        if (string.IsNullOrWhiteSpace(server))
        {
            return null;
        }

        return string.IsNullOrWhiteSpace(database) ? server : $"{server} ({database})";
    }

    /// <summary>
    /// Forgets the registration flag and any in-flight attempt so a test can observe registration order. Registration is
    /// irreversible in production (<see cref="SqlAuthenticationProvider"/> has no unregister), and tests open no
    /// connections, so the installed provider is inert.
    /// </summary>
    internal static void ResetForTests()
    {
        lock (Gate)
        {
            _registered = false;
            _present = null;
            Interlocked.Exchange(ref s_current, null);
            s_acquisitionTarget.Value = null;
        }
    }

    /// <summary>
    /// The driver's callback. Attributes the challenge, then hands the attempt that will show it to the presenter.
    /// <para>Returns a completed task: the driver awaits this before polling, so anything awaited here is subtracted from
    /// the user's three minutes.</para>
    /// <para>A throwing presenter cancels the attempt instead of propagating. <c>DeviceCodeRequest.ExecuteAsync</c> awaits
    /// this callback with no <c>catch</c>, so an exception would surface as an authentication failure about a window, and
    /// not ending the attempt means a three-minute wait for a code that was never displayed.</para>
    /// </summary>
    private static Task OnDeviceCodeIssued(Microsoft.Identity.Client.DeviceCodeResult result)
    {
        /* DeviceCode is deliberately not copied across - see EntraDeviceCodeChallenge. */
        var challenge = new EntraDeviceCodeChallenge(
            result.UserCode ?? string.Empty,
            result.VerificationUrl ?? string.Empty);

        /* Whose acquisition this is, recorded by EntraDeviceCodeProvider one frame above this
           callback. It is the only provenance this process has, and Claim is where it decides
           something: "the slot is empty" is not attribution, because it is equally true of an
           attempt whose own code has just arrived and of an attempt still waiting while some other
           connection's code arrives first.

           Unowned is the normal outcome for the connections Lite opens without wrapping them in
           Begin - a plan fetch, an MCP read, a Query Store backfill, the excluded-databases picker
           - and their codes are still shown, named from their own acquisitions. A code nobody can
           read is a guaranteed failure, and showing it removes that outcome from every present and
           future call site at once rather than one wrapped site at a time. What an unowned prompt
           does not have is the early return: cancelling it closes the window without completing a
           waiting OpenAsync, and there is no waiting OpenAsync behind an unwrapped read. */
        var acquired = CurrentAcquisitionTarget;
        var attempt = Claim(challenge, acquired, out var unowned, out _);

        /* The user code is short, single-use, and useless without the device code the app never
           holds; the URL is public. Logged because "did the tenant issue a code at all" is the first
           question a failure report has to answer, and a screenshot cannot be searched. */
        AppLogger.Info(
            LogSource,
            $"Device code issued for {attempt.Target ?? "a background connection"}: enter "
                + $"{challenge.UserCode} at {challenge.VerificationUrl}. The driver stops waiting "
                + "after three minutes."
                + (unowned
                    ? " This code did not take a waiting sign-in's slot, so closing the prompt hides "
                        + "the code without ending the attempt."
                    : string.Empty));

        try
        {
            _present?.Invoke(attempt);
        }
        catch (Exception ex)
        {
            AppLogger.Error(
                LogSource,
                "Could not show the device code, so the sign-in was cancelled rather than left to "
                    + "expire unseen.",
                ex);
            attempt.Cancel();
        }

        return Task.CompletedTask;
    }
}
