#if ACTRIUM_CORE_BINDINGS && ACTRIUM_RUNTIME_BINDINGS
using System.IO.Compression;
using System.Collections.Frozen;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using uniffi.actr;
using Runtime = uniffi.actr.ActrMethods;

namespace Actrium.Windows;

internal sealed record ActrRealmServicePlan(
    DiscoveredRealm Realm, VerifiedRealmFront Front, byte[] Archive, FrozenSet<string> Routes, string[] Events,
    bool ReplyStreamsAllowed, bool UploadsAllowed)
{
    private static readonly JsonSerializerOptions LiteralOptions = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    internal static bool IsValidCallTimeout(long timeoutMs) => timeoutMs is >= 1 and <= 300_000;

    public void ValidateCall(string route, long timeoutMs, int payloadBytes)
    {
        if (!Routes.Contains(route) || !IsValidCallTimeout(timeoutMs) || payloadBytes > 1_048_576)
            throw new InvalidDataException("The Service call is outside the verified Front's declared capabilities or limits.");
    }

    public void ValidateReplyStream(string streamId)
    {
        if (!ReplyStreamsAllowed || !IsValidStreamId(streamId))
            throw new InvalidDataException("The Front cannot register this Service reply stream.");
    }

    public void ValidateUpload(string streamId, long payloadBytes, int chunkBytes, long timeoutMs, bool referenced = false)
    {
        // The inline limit bounds the IPC payload. Each Service sets its own referenced upload size limit.
        if (!UploadsAllowed || !IsValidStreamId(streamId) || (!referenced && payloadBytes > 7 * 1024 * 1024)
            || chunkBytes is < 1 or > 65_535 || timeoutMs is < 1 or > 300_000)
            throw new InvalidDataException("The Service upload is outside the verified Front's declared capabilities or limits.");
    }

    private static bool IsValidStreamId(string streamId) => streamId.Length is >= 1 and <= 128
        && streamId.All(character => char.IsAsciiLetterOrDigit(character) || character is '_' or '-');

    public string BuildConfiguration(string directory)
    {
        using var document = JsonDocument.Parse(Realm.ProfileBody);
        var provider = document.RootElement.GetProperty("provider");
        var signaling = provider.GetProperty("signaling").EnumerateArray()
            .OrderBy(server => server.GetProperty("priority").GetInt32())
            .First().GetProperty("url").GetString();
        if (!Uri.TryCreate(signaling, UriKind.Absolute, out var signalUri) || signalUri.Scheme != "wss")
            throw new InvalidDataException("The Realm Profile does not specify secure signaling.");
        var ice = provider.GetProperty("ice").EnumerateArray()
            .SelectMany(server => server.GetProperty("urls").EnumerateArray().Select(url => url.GetString()!)).ToArray();
        var stun = ice.Where(url => url.StartsWith("stun:", StringComparison.Ordinal) || url.StartsWith("stuns:", StringComparison.Ordinal));
        var turn = ice.Where(url => url.StartsWith("turn:", StringComparison.Ordinal) || url.StartsWith("turns:", StringComparison.Ordinal));
        string Literal<T>(T value) => JsonSerializer.Serialize(value, LiteralOptions);
        var configuration = $"""
            edition = 1
            [signaling]
            url = {Literal(signaling)}
            [issuer_endpoint]
            url = {Literal(Realm.Profile.issuerUrl)}
            [deployment]
            realm = {Literal(Realm.Profile.realmName)}
            [hyper]
            data_dir = {Literal(directory)}
            [discovery]
            visible = false
            [webrtc]
            stun_urls = {Literal(stun)}
            turn_urls = {Literal(turn)}
            [[acl.rules]]
            permission = "allow"
            type = {Literal(Realm.Profile.serviceType)}
            realm = "self"
            [[trust]]
            kind = "static"
            pubkey_b64 = {Literal(Front.SigningKey.publicKeyBase64)}
            """;
        if (Realm.Profile.verifier is not { } verifier)
            return configuration;
        return configuration + "\n" + $"""
            [verifier]
            url = {Literal(verifier.url)}
            public_key = {Literal(verifier.publicKey)}
            policy_digest = {Literal(verifier.policyDigest)}
            profile_sequence = {Realm.Profile.sequence.ToString(System.Globalization.CultureInfo.InvariantCulture)}
            """;
    }
}

internal sealed partial class ActrRealmService(
    ActrRealmServicePlan plan, ActrRefWrapper reference, ActrId target, RealmMembership membership,
    RealmDeviceSigner signer, string directory, Channel<ServiceEventBridge> events) : IAsyncDisposable
{
    private readonly object stopGate = new();
    private readonly CancellationTokenSource lifetime = new();
    private readonly ActrRealmReplyStreams replyStreams = new(target,
        reference.RegisterServiceStream, reference.UnregisterServiceStream,
        count => reference.DiscoverServiceCandidates(plan.Front.ServiceType, count));
    private Task? stopTask;

    public ChannelReader<ServiceEventBridge> Events { get; } = events.Reader;

    public static async Task<ActrRealmServicePlan?> ReadPlanAsync(
        DiscoveredRealm realm, VerifiedRealmFront front, CancellationToken cancellation = default)
    {
        if (front.Launch.CapabilityManifest is not { } entryPath)
            return null;
        var archive = await ActrPackageLoader.ReadArchiveAsync(front.Launch.ArchivePath, cancellation).ConfigureAwait(false);
        if (ActrPackageLoader.ArchiveDigest(archive) != front.Launch.Digest)
            throw new InvalidDataException("The verified Realm Front in the archive cache changed.");
        using var zip = new ZipArchive(new MemoryStream(archive), ZipArchiveMode.Read);
        var entry = zip.GetEntry(entryPath) ?? throw new InvalidDataException("The signed capability manifest is missing.");
        await using var bytes = entry.Open();
        var capabilities = await JsonSerializer.DeserializeAsync<CapabilityDocument>(bytes, cancellationToken: cancellation)
            .ConfigureAwait(false) ?? throw new InvalidDataException("The signed capability manifest is invalid.");
        var modules = capabilities.HostModules
            ?? throw new InvalidDataException("The signed capability manifest has no Host module map.");
        var service = modules.GetValueOrDefault("service") ?? modules.GetValueOrDefault("host:service");
        if (service?.Rpc is not { Length: > 0 } && service?.Events is not { Length: > 0 })
            return null;
        var key = Convert.FromBase64String(front.SigningKey.publicKeyBase64);
        var metadata = Runtime.ActriumSessionMetadataForFront(archive, key, front.ServiceType, realm.Profile.serviceSha256);
        var streamMethods = new[] { "service-stream", "host:service-stream" }
            .SelectMany(module => modules.GetValueOrDefault(module)?.Rpc ?? []).ToHashSet(StringComparer.Ordinal);
        var permissions = front.Launch.RequiredCapabilities;
        var replyStreams = streamMethods.Contains("register")
            && (permissions.Contains("host:service-stream") || permissions.Contains("host:service-stream.register"));
        var uploads = streamMethods.IsSupersetOf(["send", "closeUpload"])
            && permissions.Contains("host:service-stream.send") && permissions.Contains("host:service-stream.closeUpload")
            && metadata.ProgramCapabilities.Contains("host:service-stream.send");
        return new ActrRealmServicePlan(realm, front, archive, metadata.Routes.Select(route => route.Route).ToFrozenSet(StringComparer.Ordinal),
            service.Events?.Distinct(StringComparer.Ordinal).ToArray() ?? [], replyStreams, uploads);
    }

    public static async Task<ActrRealmService> StartAsync(
        string root, ActrRealmServicePlan plan, CancellationToken cancellation = default,
        Action<ActrException?>? observeConnectionFailure = null, ActrTabTopology? topology = null)
    {
        cancellation.ThrowIfCancellationRequested();
        var loader = new ActrRealmFrontLoader(root);
        if (!loader.IsCurrent(plan.Realm, plan.Front))
            throw new InvalidDataException("The Realm Front's trust changed before creating the Service session.");
        var directory = Path.Combine(root, "actr", "sessions", Guid.NewGuid().ToString("N"));
        var profile = plan.Realm.Profile;
        var signer = new ActrRealmTrustStore(root).OpenSigner(profile.realmName);
        RealmMembership? membership = null;
        ActrRefWrapper? reference = null;
        try
        {
            Directory.CreateDirectory(directory);
            var config = Path.Combine(directory, "actr.toml");
            await File.WriteAllTextAsync(config, plan.BuildConfiguration(directory), cancellation).ConfigureAwait(false);
            membership = new RealmMembership(profile.realmName, profile.providerId, profile.issuerUrl, signer, false);
            var events = Channel.CreateBounded<ServiceEventBridge>(new BoundedChannelOptions(128)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true,
                AllowSynchronousContinuations = false,
            });
            using var node = await ActrNode.NewFromFrontWithMembershipAndEvents(
                config, plan.Archive, plan.Front.ServiceType, membership, plan.Events, new EventRelay(events.Writer))
                .ConfigureAwait(false);
            reference = await node.Start().ConfigureAwait(false);
            if (topology is not null) reference.BindTabTopology(topology);
            var target = await ConnectAsync(
                () => reference.DiscoverService(plan.Front.ServiceType),
                peer => reference.PreparePeerRpc(peer, 5_000),
                TimeSpan.FromSeconds(30), cancellation, observeConnectionFailure).ConfigureAwait(false);
            reference.SetServiceEventPeer(target);
            cancellation.ThrowIfCancellationRequested();
            if (!loader.IsCurrent(plan.Realm, plan.Front))
                throw new InvalidDataException("The Realm Front's trust changed while the Service session was connecting.");
            return new ActrRealmService(plan, reference, target, membership, signer, directory, events);
        }
        catch
        {
            await StopAsync(reference, membership, signer, directory).ConfigureAwait(false);
            throw;
        }
    }

    internal static async Task<ActrId> ConnectAsync(Func<Task<ActrId>> discover,
        Func<ActrId, Task> prepare, TimeSpan timeout, CancellationToken cancellation,
        Action<ActrException?>? observeConnectionFailure = null)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellation);
        deadline.CancelAfter(timeout);
        ActrException? lastFailure = null;
        void Remember(ActrException? error)
        {
            lastFailure = error;
            observeConnectionFailure?.Invoke(error);
        }
        try
        {
            var peer = await DiscoverAsync(discover, Remember, deadline.Token).ConfigureAwait(false);
            Remember(null);
            await PrepareAsync(peer, prepare, Remember, deadline.Token).ConfigureAwait(false);
            Remember(null);
            return peer;
        }
        catch (OperationCanceledException error) when (deadline.IsCancellationRequested && !cancellation.IsCancellationRequested)
        {
            const string message = "The Realm's selected Service did not become ready.";
            throw lastFailure is null
                ? new TimeoutException(message, error)
                : new TimeoutException($"{message} {lastFailure.Message}", lastFailure);
        }
    }

    private static async Task<ActrId> DiscoverAsync(Func<Task<ActrId>> discover,
        Action<ActrException> remember, CancellationToken cancellation)
    {
        while (true)
        {
            cancellation.ThrowIfCancellationRequested();
            try
            {
                return await discover().WaitAsync(cancellation).ConfigureAwait(false);
            }
            catch (ActrException error)
            {
                remember(error);
                if (error is not (ActrException.NotFound or ActrException.Unavailable
                    or ActrException.ConnectionNotReady or ActrException.TimedOut))
                    throw;
                await Task.Delay(500, cancellation).ConfigureAwait(false);
            }
        }
    }

    private static async Task PrepareAsync(ActrId peer, Func<ActrId, Task> prepare,
        Action<ActrException> remember, CancellationToken cancellation)
    {
        // PreparePeerRpc already tries the available transports. Give a
        // transient readiness failure one more attempt on the discovered peer.
        for (var attempt = 0; ; attempt++)
        {
            cancellation.ThrowIfCancellationRequested();
            try
            {
                await prepare(peer).WaitAsync(cancellation).ConfigureAwait(false);
                return;
            }
            catch (ActrException error)
            {
                remember(error);
                if (attempt > 0 || error is not (ActrException.ConnectionNotReady or ActrException.TimedOut))
                    throw;
                await Task.Delay(500, cancellation).ConfigureAwait(false);
            }
        }
    }

    public async Task<byte[]> CallAsync(string route, byte[] payload, long timeoutMs, CancellationToken cancellation = default)
    {
        plan.ValidateCall(route, timeoutMs, payload.Length);
        using var linked = LinkOperation(cancellation);
        linked.Token.ThrowIfCancellationRequested();
        var reply = await reference.CallPeer(target, route, payload, timeoutMs).WaitAsync(linked.Token).ConfigureAwait(false);
        linked.Token.ThrowIfCancellationRequested();
        return reply;
    }

    private CancellationTokenSource LinkOperation(CancellationToken cancellation)
    {
        lock (stopGate)
        {
            ObjectDisposedException.ThrowIf(stopTask is not null, this);
            return CancellationTokenSource.CreateLinkedTokenSource(cancellation, lifetime.Token);
        }
    }

    public ValueTask DisposeAsync()
    {
        lock (stopGate)
        {
            return new ValueTask(stopTask ??= StopSessionAsync());
        }
    }

    private async Task StopSessionAsync()
    {
        lifetime.Cancel();
        events.Writer.TryComplete();
        try
        {
            await replyStreams.DisposeAsync().ConfigureAwait(false);
            await StopAsync(reference, membership, signer, directory).ConfigureAwait(false);
        }
        finally
        {
            lifetime.Dispose();
        }
    }

    private static async Task StopAsync(ActrRefWrapper? reference, RealmMembership? membership,
        RealmDeviceSigner signer, string directory)
    {
        try
        {
            if (reference is not null)
            {
                reference.Shutdown();
                await reference.WaitForShutdown().ConfigureAwait(false);
            }
        }
        finally
        {
            reference?.Dispose();
            membership?.Dispose();
            signer.Dispose();
            if (Directory.Exists(directory))
                Directory.Delete(directory, recursive: true);
        }
    }

    private sealed record CapabilityDocument([property: JsonPropertyName("hostModules")] Dictionary<string, ServiceModule>? HostModules);

    private sealed record ServiceModule(
        [property: JsonPropertyName("rpc")] string[]? Rpc, [property: JsonPropertyName("events")] string[]? Events);

    private sealed class EventRelay(ChannelWriter<ServiceEventBridge> writer) : ServiceEventListener
    {
        public void OnEvent(ServiceEventBridge @event) => writer.TryWrite(@event);
    }
}
#endif
