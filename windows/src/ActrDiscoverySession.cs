using System.Text.Json;

namespace Actrium.Windows;

internal sealed record ActrDiscoveryDependency(string Alias, string TargetPackage);
internal sealed record ActrDiscoveryPackage(string Reference, string ActrType, ActrDiscoveryDependency[] Dependencies);
internal sealed record ActrDiscoveryConnection(string FrontId, string ServiceId, string Kind);
internal sealed record ActrDiscoveryInstances(
    string ActrType, string[] ActrIds, bool LimitReached = false, string? ErrorMessage = null);
internal sealed record ActrDiscoveryApp(string DisplayName, string ProviderId, string ProfileSequence, string? VerifierUrl);
internal sealed record ActrDiscoverySnapshot(
    string Realm, string FrontPackage, string PrimaryPackage, ActrDiscoveryPackage[] Packages,
    ActrDiscoveryInstances[] Instances, ActrDiscoveryConnection? Connection = null, Guid? DiscoveryId = null,
    ActrDiscoveryApp? App = null, string[][]? ActiveEdges = null);

internal static class ActrDiscoveryGraph
{
#if ACTRIUM_CORE_BINDINGS
    public static ActrDiscoverySnapshot FromProfile(uniffi.actrium_core.AppProfileInfo profile)
    {
        var packages = profile.packages.Select(package => new ActrDiscoveryPackage(package.reference, package.actrType,
            package.dependencies.Select(dependency => new ActrDiscoveryDependency(dependency.alias, dependency.targetPackage)).ToArray()))
            .ToArray();
        var app = new ActrDiscoveryApp(profile.displayName, profile.providerId,
            profile.sequence.ToString(System.Globalization.CultureInfo.InvariantCulture), profile.verifier?.url);
        return new ActrDiscoverySnapshot(profile.realmName, profile.frontPackage, profile.primaryPackage, packages, [], App: app);
    }
#endif

    public static async Task<ActrDiscoveryInstances[]> DiscoverInstancesAsync(
        IEnumerable<ActrDiscoveryPackage> packages,
        Func<string, CancellationToken, Task<ActrDiscoveryInstances>> lookup,
        Func<ActrDiscoveryInstances, Task> publish, CancellationToken cancellation)
    {
        var types = packages.Select(package => package.ActrType).Distinct(StringComparer.Ordinal);
        var instances = await Task.WhenAll(types.Select(async type =>
        {
            cancellation.ThrowIfCancellationRequested();
            var result = await lookup(type, cancellation).ConfigureAwait(false);
            cancellation.ThrowIfCancellationRequested();
            await publish(result).WaitAsync(cancellation).ConfigureAwait(false);
            return result;
        })).ConfigureAwait(false);
        return instances.OrderBy(result => result.ActrType, StringComparer.Ordinal).ToArray();
    }
}

internal sealed record ActrDiscoverySourceTab(Guid TabId, string Title, IActrDiscoverySource Source);
internal sealed record ActrDiscoveryAssurance(string? ValueJson, string? UnavailableCode);

internal interface IActrDiscoverySource
{
    event Action? TopologyChanged;
    Guid BindingId { get; }
    string RealmName { get; }
    Task<ActrDiscoverySnapshot> DiscoverAsync(Func<object, Task> publish, CancellationToken cancellation);
    Task<ActrDiscoveryAssurance> ReviewAsync(ActrDiscoverySnapshot snapshot, CancellationToken cancellation);
    Task<ActrDiscoveryAssurance> DetailAsync(
        ActrDiscoverySnapshot snapshot, string actrId, string digest, CancellationToken cancellation);
}

internal sealed class ActrDiscoveryException(string code, string message, Exception? inner = null) : Exception(message, inner)
{
    public string Code { get; } = code;
}

internal sealed class ActrDiscoverySession(Guid tabId, SynchronizationContext ui,
    Func<bool> isOpen, Func<IReadOnlyList<ActrDiscoverySourceTab>> openTabs)
{
    private sealed record Scope(Guid TabId, Guid SourceTabId, Guid SourceBindingId, Guid DiscoveryId);
    private sealed record Review(Guid Id, JsonElement Rows);
    private sealed record Selection(Scope Scope, IActrDiscoverySource Source, ActrDiscoverySnapshot Snapshot)
    {
        public Review? Review { get; set; }
        public Guid PendingReview { get; set; }
    }

    private Guid discoveryId;
    private Selection? selection;
    private Action? stopWatching;

    public void StopWatching()
    {
        stopWatching?.Invoke();
        stopWatching = null;
    }

    public Task<object?> ReceiveAsync(JsonElement request, Func<string, object, Task> publish, CancellationToken cancellation) =>
        OnUiAsync(async () =>
        {
            try
            {
                return await DispatchAsync(request, publish, cancellation);
            }
            catch (ActrDiscoveryException error)
            {
                return new { error = new { code = error.Code, message = error.Message } };
            }
        }, cancellation);

    private Task<T> OnUiAsync<T>(Func<Task<T>> operation, CancellationToken cancellation)
    {
        if (SynchronizationContext.Current == ui)
            return operation();
        var completion = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        ui.Post(async _ =>
        {
            try
            {
                cancellation.ThrowIfCancellationRequested();
                completion.SetResult(await operation());
            }
            catch (Exception error)
            {
                completion.SetException(error);
            }
        }, null);
        return completion.Task.WaitAsync(cancellation);
    }

    private async Task<object?> DispatchAsync(JsonElement request, Func<string, object, Task> publish, CancellationToken cancellation)
    {
        cancellation.ThrowIfCancellationRequested();
        var payload = request.GetProperty("payload");
        if (!isOpen() || payload.GetProperty("tabId").GetGuid() != tabId)
            throw Changed();
        return request.GetProperty("method").GetString() switch
        {
            "discovery.list" => ListTabs(),
            "discovery.graph" => await DiscoverAsync(payload, publish, cancellation),
            "discovery.assurance" => await ReviewAsync(payload, cancellation),
            "discovery.detail" => await DetailAsync(payload, cancellation),
            _ => throw new InvalidDataException("Unknown ACTR Discovery operation."),
        };
    }

    private object ListTabs()
    {
        StopWatching();
        discoveryId = Guid.Empty;
        selection = null;
        return openTabs().Select(tab => new
        {
            tab.TabId, tab.Source.BindingId, tab.Title, realm = tab.Source.RealmName,
        }).ToArray();
    }

    private async Task<ActrDiscoverySnapshot> DiscoverAsync(
        JsonElement payload, Func<string, object, Task> publish, CancellationToken cancellation)
    {
        var scope = new Scope(tabId, payload.GetProperty("sourceTabId").GetGuid(),
            payload.GetProperty("sourceBindingId").GetGuid(), Guid.NewGuid());
        var requestId = payload.GetProperty("requestId").GetInt64();
        StopWatching();
        discoveryId = scope.DiscoveryId;
        selection = null;
        var source = FindSource(scope) ?? throw Changed();
        void Refresh() => ui.Post(async _ =>
        {
            if (!isOpen() || discoveryId != scope.DiscoveryId) return;
            try
            {
                await publish("realmDiscoveryProgress", new { topologyChanged = scope.SourceBindingId });
            }
            catch (Exception error) when (error is IOException or OperationCanceledException or ObjectDisposedException)
            {
                System.Diagnostics.Trace.TraceWarning("Could not deliver the topology update ({0}).", error.GetType().Name);
            }
        }, null);
        source.TopologyChanged += Refresh;
        stopWatching = () => source.TopologyChanged -= Refresh;
        ActrDiscoverySnapshot snapshot;
        try
        {
            snapshot = await source.DiscoverAsync(update => OnUiAsync(async () =>
            {
                RequireCurrent(scope, source, cancellation);
                await publish("realmDiscoveryProgress", new { requestId, update }).WaitAsync(cancellation);
                return true;
            }, cancellation), cancellation);
        }
        finally
        {
            RequireCurrent(scope, source, cancellation);
        }
        snapshot = snapshot with { DiscoveryId = scope.DiscoveryId };
        selection = new Selection(scope, source, snapshot);
        return snapshot;
    }

    private async Task<object> ReviewAsync(JsonElement payload, CancellationToken cancellation)
    {
        var selected = GetSelection(payload, cancellation);
        var reviewId = Guid.NewGuid();
        selected.PendingReview = reviewId;
        var report = await selected.Source.ReviewAsync(selected.Snapshot, cancellation);
        RequireCurrent(selected.Scope, selected.Source, cancellation);
        if (selected.PendingReview != reviewId)
            throw Changed();

        if (report.ValueJson is null)
        {
            selected.Review = null;
            return new { source = selected.Scope, reviewId, rows = Array.Empty<object>(),
                application = new { status = "UNKNOWN", unavailableCode = report.UnavailableCode ?? "ASSURANCE_INVALID" } };
        }

        using var document = JsonDocument.Parse(report.ValueJson);
        var rows = document.RootElement.GetProperty("rows").Clone();
        selected.Review = new Review(reviewId, rows);
        return new { source = selected.Scope, reviewId, rows, application = document.RootElement.GetProperty("application").Clone() };
    }

    private async Task<object> DetailAsync(JsonElement payload, CancellationToken cancellation)
    {
        var selected = GetSelection(payload, cancellation);
        var reviewId = payload.GetProperty("reviewId").GetGuid();
        var actrId = payload.GetProperty("actrId").GetString() ?? throw Changed();
        var digest = payload.GetProperty("expectedStateDigestHex").GetString() ?? throw Changed();
        RequireReview(selected, reviewId, actrId, digest);
        var report = await selected.Source.DetailAsync(selected.Snapshot, actrId, digest, cancellation);
        RequireCurrent(selected.Scope, selected.Source, cancellation);
        RequireReview(selected, reviewId, actrId, digest);
        if (report.ValueJson is null)
            throw new ActrDiscoveryException(report.UnavailableCode ?? "ASSURANCE_INVALID", "Verifier details are unavailable.");
        using var document = JsonDocument.Parse(report.ValueJson);
        return new { reviewId, evidence = document.RootElement.Clone() };
    }

    private Selection GetSelection(JsonElement payload, CancellationToken cancellation)
    {
        var scope = new Scope(tabId, payload.GetProperty("sourceTabId").GetGuid(),
            payload.GetProperty("sourceBindingId").GetGuid(), payload.GetProperty("discoveryId").GetGuid());
        if (selection is not { } selected || selected.Scope != scope)
            throw Changed();
        RequireCurrent(scope, selected.Source, cancellation);
        return selected;
    }

    private static void RequireReview(Selection selection, Guid reviewId, string actrId, string digest)
    {
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        if (selection.Review is not { } review || review.Id != reviewId || !review.Rows.EnumerateArray().Any(row =>
            row.GetProperty("actrId").GetString() == actrId
            && row.GetProperty("stateDigestHex").GetString() == digest
            && row.TryGetProperty("validUntilMs", out var validUntil)
            && validUntil.ValueKind == JsonValueKind.Number && validUntil.GetInt64() > now))
            throw new ActrDiscoveryException("STATE_CHANGED", "The reviewed Actr state is no longer current.");
    }

    private IActrDiscoverySource? FindSource(Scope scope) => openTabs()
        .FirstOrDefault(tab => tab.TabId == scope.SourceTabId && tab.Source.BindingId == scope.SourceBindingId)?.Source;

    private void RequireCurrent(Scope scope, IActrDiscoverySource source, CancellationToken cancellation)
    {
        cancellation.ThrowIfCancellationRequested();
        if (!isOpen() || discoveryId != scope.DiscoveryId || FindSource(scope) != source)
            throw Changed();
    }

    private static ActrDiscoveryException Changed() =>
        new("discovery_service_changed", "The selected application or Discovery page changed. Refresh the graph.");
}
