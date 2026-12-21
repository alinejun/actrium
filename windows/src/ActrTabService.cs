#if ACTRIUM_CORE_BINDINGS && ACTRIUM_RUNTIME_BINDINGS
using System.Collections.Concurrent;
using System.Text.Json;
using uniffi.actr;

namespace Actrium.Windows;

internal sealed partial class ActrTabService(string root, DiscoveredRealm realm, VerifiedRealmFront front,
    Func<string, byte[], long, CancellationToken, Task<IActrRealmUpload>>? openUpload = null) : IAsyncDisposable, IActrDiscoverySource
{
    private readonly object gate = new();
    private readonly Lazy<ActrTabTopology> topology = new(() => new ActrTabTopology(
        JsonSerializer.Serialize(ActrDiscoveryGraph.FromProfile(realm.Profile).Packages, new JsonSerializerOptions(JsonSerializerDefaults.Web))));
    public event Action? TopologyChanged;
    private readonly CancellationTokenSource lifetime = new();
    private readonly ConcurrentDictionary<string, IActrRealmUpload> uploads = new();
    private ServiceStartup? session;
    private bool closed;

    public async Task<object?> ReceiveAsync(JsonElement request, CancellationToken cancellation, ActrFileReferences? references = null)
    {
        var method = request.GetProperty("method").GetString();
        var payload = request.GetProperty("payload");
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellation, lifetime.Token);
        if (method is "service.stream.register" or "service.events.subscribe" or "service.events.unsubscribe")
            return await HandleSubscriptionAsync(method, payload, linked.Token).ConfigureAwait(false);
        if (method == "service.topology")
        {
            linked.Token.ThrowIfCancellationRequested();
            RequireCurrentTrust();
            if (!front.Launch.Declares("host:tab.setActiveTopology") && !front.Launch.Declares("host:tab"))
                throw new InvalidDataException("The Front cannot select a topology.");
            topology.Value.SetActiveTopology(payload.GetProperty("edges").GetString()
                ?? throw new InvalidDataException("Missing topology edges."));
            TopologyChanged?.Invoke();
            return null;
        }
        if (method == "service.upload")
            return await HandleUploadAsync(payload, references, linked.Token).ConfigureAwait(false);
        if (method != "service.call")
            throw new InvalidOperationException("This ACTR Service capability is unavailable.");
        return await CallServiceAsync(payload, linked.Token).ConfigureAwait(false);
    }

    private async Task<object> CallServiceAsync(JsonElement payload, CancellationToken cancellation)
    {
        using var deadline = new ActrServiceCallDeadline(Timeout(payload), cancellation);
        var route = Route(payload);
        var bytes = Bytes(payload);
        var startup = GetOrStartService();
        var service = await deadline.WaitForConnectionAsync(startup.Task, () => startup.LastFailure).ConfigureAwait(false);
        var response = await deadline.CallAsync((remainingMs, token) => service.CallAsync(route, bytes, remainingMs, token))
            .ConfigureAwait(false);
        return new { payloadBase64 = Convert.ToBase64String(response) };
    }

    private async Task<object?> HandleUploadAsync(JsonElement payload, ActrFileReferences? references, CancellationToken cancellation)
    {
        var action = payload.GetProperty("action").GetString();
        var timeout = Timeout(payload);
        if (action == "open")
        {
            var route = Route(payload);
            var bytes = Bytes(payload);
            var upload = openUpload is null
                ? await OpenServiceUploadAsync(route, bytes, timeout, cancellation).ConfigureAwait(false)
                : await openUpload(route, bytes, timeout, cancellation).ConfigureAwait(false);
            var uploadId = Guid.NewGuid().ToString("D");
            if (!uploads.TryAdd(uploadId, upload))
            {
                upload.Dispose();
                throw new InvalidOperationException("The Service upload ID is already in use.");
            }
            if (cancellation.IsCancellationRequested && uploads.TryRemove(uploadId, out var cancelled))
                cancelled.Dispose();
            cancellation.ThrowIfCancellationRequested();
            return new { payloadBase64 = Convert.ToBase64String(upload.InitialReply.Span), uploadId };
        }
        var id = payload.GetProperty("uploadId").GetString() ?? throw new InvalidDataException("Missing Service upload ID.");
        if (action == "close")
        {
            if (uploads.TryRemove(id, out var upload))
                upload.Dispose();
            return new { payloadBase64 = "" };
        }
        if (!uploads.TryGetValue(id, out var active))
            throw new InvalidOperationException("The Service upload is no longer active.");
        if (action == "send")
        {
            await SendUploadAsync(active, payload, references, timeout, cancellation).ConfigureAwait(false);
            return new { payloadBase64 = "" };
        }
        if (action != "continue")
            throw new InvalidDataException("Unknown Service upload action.");
        var response = await active.CallAsync(Route(payload), Bytes(payload), timeout, cancellation).ConfigureAwait(false);
        return new { payloadBase64 = Convert.ToBase64String(response) };
    }

    private static async Task SendUploadAsync(IActrRealmUpload upload, JsonElement payload,
        ActrFileReferences? references, long timeout, CancellationToken cancellation)
    {
        var streamId = payload.GetProperty("streamId").GetString()
            ?? throw new InvalidDataException("Missing Service upload stream ID.");
        var chunkSize = payload.GetProperty("chunkSize").GetInt32();
        if (payload.TryGetProperty("fileId", out _))
        {
            if (payload.TryGetProperty("payloadBase64", out _) || references is null)
                throw new InvalidDataException("Invalid Service upload file reference.");
            using var file = references.Acquire(ActrFileReferences.ReadId(payload));
            await upload.SendAsync(streamId, file, chunkSize, timeout, cancellation).ConfigureAwait(false);
        }
        else
        {
            await upload.SendAsync(streamId, Bytes(payload), chunkSize, timeout, cancellation).ConfigureAwait(false);
        }
    }

    private async Task<IActrRealmUpload> OpenServiceUploadAsync(string route, byte[] bytes, long timeout, CancellationToken cancellation)
    {
        var service = await ConnectAsync(cancellation).ConfigureAwait(false);
        return await service.OpenUploadAsync(route, bytes, timeout, cancellation).ConfigureAwait(false);
    }

    private Task<ActrRealmService> ConnectAsync(CancellationToken cancellation) =>
        GetOrStartService().Task.WaitAsync(cancellation);

    private ServiceStartup GetOrStartService()
    {
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(closed, this);
            if (session is null || session.Task.IsFaulted)
                session = new ServiceStartup(observe => StartAsync(lifetime.Token, observe));
            return session;
        }
    }

    private sealed class ServiceStartup
    {
        private ActrException? lastFailure;
        public Task<ActrRealmService> Task { get; }
        public ActrException? LastFailure => Volatile.Read(ref lastFailure);

        public ServiceStartup(Func<Action<ActrException?>, Task<ActrRealmService>> start)
        {
            Task = start(error => Volatile.Write(ref lastFailure, error));
        }
    }

    private async Task<ActrRealmService> StartAsync(CancellationToken cancellation, Action<ActrException?> observe)
    {
        var plan = await ActrRealmService.ReadPlanAsync(realm, front, cancellation).ConfigureAwait(false)
            ?? throw new InvalidOperationException("The signed Front does not declare a Service.");
        declaredEvents = plan.Events.ToHashSet(StringComparer.Ordinal);
        return await ActrRealmService.StartAsync(root, plan, cancellation, observe, topology.Value).ConfigureAwait(false);
    }

    private static string Route(JsonElement payload) =>
        payload.GetProperty("route").GetString() ?? throw new InvalidDataException("Missing Service route.");

    private static byte[] Bytes(JsonElement payload) =>
        payload.GetProperty("payloadBase64").GetBytesFromBase64();

    private static long Timeout(JsonElement payload) => payload.GetProperty("timeoutMs").GetInt64();

    public async ValueTask DisposeAsync()
    {
        Task<ActrRealmService>? startup;
        lock (gate)
        {
            if (closed)
                return;
            closed = true;
            startup = session?.Task;
        }
        lifetime.Cancel();
        foreach (var item in uploads)
            if (uploads.TryRemove(item.Key, out var upload))
                upload.Dispose();
        try
        {
            if (startup is not null)
            {
                var service = await startup.ConfigureAwait(false);
                await service.DisposeAsync().ConfigureAwait(false);
            }
        }
        catch when (startup is { IsCanceled: true } or { IsFaulted: true })
        {
            // Startup faults are returned to its callers before teardown.
        }
        finally
        {
            if (topology.IsValueCreated) topology.Value.Dispose();
            lifetime.Dispose();
        }
    }
}
#endif
