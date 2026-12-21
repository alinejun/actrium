#if ACTRIUM_CORE_BINDINGS && ACTRIUM_RUNTIME_BINDINGS
namespace Actrium.Windows;

internal sealed partial class ActrTabService
{
    public Guid BindingId { get; } = Guid.NewGuid();
    public string RealmName => realm.Profile.realmName;

    public async Task<ActrDiscoverySnapshot> DiscoverAsync(Func<object, Task> publish, CancellationToken cancellation)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellation, lifetime.Token);
        deadline.CancelAfter(TimeSpan.FromSeconds(60));
        var token = deadline.Token;
        var snapshot = ActrDiscoveryGraph.FromProfile(realm.Profile) with
        {
            ActiveEdges = System.Text.Json.JsonSerializer.Deserialize<string[][]>(topology.Value.ActiveEdges()),
        };
        await publish(new { kind = "profile", snapshot }).ConfigureAwait(false);

        try
        {
            RequireCurrentTrust();
            var service = await ConnectAsync(token).ConfigureAwait(false);
            var connection = await service.ConfirmDiscoveryConnectionAsync(token).ConfigureAwait(false);
            await publish(new { kind = "connected", connection }).ConfigureAwait(false);
            var results = await ActrDiscoveryGraph.DiscoverInstancesAsync(snapshot.Packages, service.DiscoverProfileInstancesAsync,
                instances => publish(new { kind = "instances", instances }), token).ConfigureAwait(false);
            RequireCurrentTrust();
            await service.ConfirmDiscoveryConnectionAsync(token, connection).ConfigureAwait(false);
            return snapshot with { Connection = connection, Instances = results };
        }
        catch (OperationCanceledException) when (!cancellation.IsCancellationRequested && !lifetime.IsCancellationRequested)
        {
            throw new ActrDiscoveryException("discovery_timeout", "The ACTR discovery request timed out.");
        }
    }

    public async Task<ActrDiscoveryAssurance> ReviewAsync(ActrDiscoverySnapshot snapshot, CancellationToken cancellation)
    {
        RequireCurrentTrust();
        var service = await ConnectAsync(cancellation).ConfigureAwait(false);
        var result = await service.ReviewDiscoveryAsync(snapshot, cancellation).ConfigureAwait(false);
        RequireCurrentTrust();
        return result;
    }

    public async Task<ActrDiscoveryAssurance> DetailAsync(
        ActrDiscoverySnapshot snapshot, string actrId, string digest, CancellationToken cancellation)
    {
        RequireCurrentTrust();
        var service = await ConnectAsync(cancellation).ConfigureAwait(false);
        var result = await service.DiscoverEvidenceAsync(snapshot, actrId, digest, cancellation).ConfigureAwait(false);
        RequireCurrentTrust();
        return result;
    }

    private void RequireCurrentTrust()
    {
        if (!new ActrRealmFrontLoader(root).IsCurrent(realm, front))
            throw new ActrDiscoveryException("discovery_service_changed", "The Application Profile or Publisher changed. Reopen the application.");
    }
}
#endif
