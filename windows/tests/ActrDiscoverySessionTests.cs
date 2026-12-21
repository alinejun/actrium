using System.Text.Json;
using Actrium.Windows;

internal static class ActrDiscoverySessionTests
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public static async Task RunAsync()
    {
        var source = new Source();
        var page = Guid.NewGuid();
        var tab = Guid.NewGuid();
        var open = true;
        var tabs = new List<ActrDiscoverySourceTab> { new(tab, "Test Realm", source) };
        var session = new ActrDiscoverySession(page, new SynchronizationContext(), () => open, () => tabs);
        var progress = new List<JsonElement>();
        var changed = new TaskCompletionSource<Guid>(TaskCreationOptions.RunContinuationsAsynchronously);
        Task Publish(string kind, object value)
        {
            Equal("realmDiscoveryProgress", kind);
            var message = JsonSerializer.SerializeToElement(value, Json);
            if (message.TryGetProperty("topologyChanged", out var binding))
                changed.TrySetResult(binding.GetGuid());
            else
                progress.Add(message);
            return Task.CompletedTask;
        }
        async Task<JsonElement> Send(string operation, object payload) => JsonSerializer.SerializeToElement(
            await session.ReceiveAsync(JsonSerializer.SerializeToElement(new { method = operation, payload }),
                Publish, CancellationToken.None), Json);

        var list = await Send("discovery.list", new { tabId = page });
        Equal(tab, list[0].GetProperty("tabId").GetGuid());
        Equal(source.BindingId, list[0].GetProperty("bindingId").GetGuid());
        Equal("discovery_service_changed", ErrorCode(await Send("discovery.list", new { tabId = Guid.NewGuid() })));

        var graph = await Send("discovery.graph", new { tabId = page, sourceTabId = tab, sourceBindingId = source.BindingId, requestId = 41 });
        Equal("Sample", graph.GetProperty("app").GetProperty("displayName").GetString());
        Equal("9007199254740993", graph.GetProperty("app").GetProperty("profileSequence").GetString());
        Equal("front", graph.GetProperty("connection").GetProperty("frontId").GetString());
        Equal("rpc", graph.GetProperty("connection").GetProperty("kind").GetString());
        Equal("worker", graph.GetProperty("packages")[1].GetProperty("dependencies")[0].GetProperty("targetPackage").GetString());
        Equal(2, graph.GetProperty("instances")[0].GetProperty("actrIds").GetArrayLength());
        Equal(41, progress.Single().GetProperty("requestId").GetInt32());
        source.SelectTopology();
        Equal(source.BindingId, await changed.Task.WaitAsync(TimeSpan.FromSeconds(2)));
        var discoveryId = graph.GetProperty("discoveryId").GetGuid();
        var scope = new { tabId = page, sourceTabId = tab, sourceBindingId = source.BindingId, discoveryId };
        var review = await Send("discovery.assurance", scope);
        Equal("PRECHECK_CONTROLLED", review.GetProperty("application").GetProperty("status").GetString());
        var reviewId = review.GetProperty("reviewId").GetGuid();
        var detail = new
        {
            scope.tabId, scope.sourceTabId, scope.sourceBindingId, scope.discoveryId,
            reviewId, actrId = "front", expectedStateDigestHex = "state",
        };

        Equal("STATE_CHANGED", ErrorCode(await Send("discovery.detail", detail with { expectedStateDigestHex = "other" })));
        Equal(0, source.DetailCalls);
        var evidence = await Send("discovery.detail", detail);
        Equal(reviewId, evidence.GetProperty("reviewId").GetGuid());
        Equal(1, source.DetailCalls);

        source.Expiry = 1;
        review = await Send("discovery.assurance", scope);
        Equal("STATE_CHANGED", ErrorCode(await Send("discovery.detail", detail with { reviewId = review.GetProperty("reviewId").GetGuid() })));
        Equal(1, source.DetailCalls);

        source.BeforeReviewReturns = () => tabs[0] = new ActrDiscoverySourceTab(tab, "Replaced Realm", new Source());
        Equal("discovery_service_changed", ErrorCode(await Send("discovery.assurance", scope)));
        Equal("discovery_service_changed", ErrorCode(await Send("discovery.detail", detail)));
        open = false;
        Equal("discovery_service_changed", ErrorCode(await Send("discovery.list", new { tabId = page })));
    }

    public static async Task FindsAllProfileInstanceTypesAsync()
    {
        ActrDiscoveryPackage[] packages =
        [
            new("front", "front-type", [new("main", "service")]),
            new("service", "service-type", [new("search", "worker")]),
            new("worker", "worker-type", [new("cache", "cache")]),
            new("cache", "cache-type", []),
            new("other", "worker-type", []),
        ];
        var lookedUp = new System.Collections.Concurrent.ConcurrentBag<string>();
        var published = new System.Collections.Concurrent.ConcurrentBag<string>();
        var results = await ActrDiscoveryGraph.DiscoverInstancesAsync(packages, (type, _) =>
        {
            lookedUp.Add(type);
            return Task.FromResult(type switch
            {
                "worker-type" => new ActrDiscoveryInstances(type, ["1.test@realm.example", "2.test@realm.example"], true),
                "cache-type" => new ActrDiscoveryInstances(type, []),
                _ => new ActrDiscoveryInstances(type, ["3.test@realm.example"]),
            });
        }, instances =>
        {
            published.Add(instances.ActrType);
            return Task.CompletedTask;
        }, CancellationToken.None);

        Equal("cache-type,front-type,service-type,worker-type", string.Join(",", lookedUp.Order(StringComparer.Ordinal)));
        Equal(4, published.Count);
        var worker = results.Single(instances => instances.ActrType == "worker-type");
        Equal(2, worker.ActrIds.Length);
        Equal(true, worker.LimitReached);
        Equal(0, results.Single(instances => instances.ActrType == "cache-type").ActrIds.Length);
    }

    private static string? ErrorCode(JsonElement response) => response.GetProperty("error").GetProperty("code").GetString();

    private static void Equal<T>(T expected, T actual)
    {
        if (!EqualityComparer<T>.Default.Equals(expected, actual))
            throw new InvalidOperationException($"Expected {expected}, received {actual}.");
    }

    private sealed class Source : IActrDiscoverySource
    {
        public event Action? TopologyChanged;
        public void SelectTopology() => TopologyChanged?.Invoke();
        public Guid BindingId { get; } = Guid.NewGuid();
        public string RealmName => "test@realm.example";
        public int DetailCalls { get; private set; }
        public long Expiry { get; set; } = DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds();
        public Action? BeforeReviewReturns { get; set; }

        public async Task<ActrDiscoverySnapshot> DiscoverAsync(Func<object, Task> publish, CancellationToken cancellation)
        {
            ActrDiscoveryPackage[] packages =
            [
                new("front", "front-type", [new("main", "service")]),
                new("service", "service-type", [new("search", "worker")]),
                new("worker", "worker-type", []),
            ];
            var snapshot = new ActrDiscoverySnapshot(RealmName, "front", "service", packages, [],
                App: new ActrDiscoveryApp("Sample", "example.test", "9007199254740993", null));
            await publish(new { kind = "profile", snapshot });
            return snapshot with
            {
                Connection = new("front", "service", "rpc"),
                Instances = [new("worker-type", ["worker-1", "worker-2"])],
            };
        }

        public Task<ActrDiscoveryAssurance> ReviewAsync(ActrDiscoverySnapshot snapshot, CancellationToken cancellation)
        {
            BeforeReviewReturns?.Invoke();
            var report = JsonSerializer.Serialize(new
            {
                application = new { status = "PRECHECK_CONTROLLED" },
                rows = new[] { new { actrId = snapshot.Connection?.FrontId, stateDigestHex = "state", validUntilMs = Expiry } },
            });
            return Task.FromResult(new ActrDiscoveryAssurance(report, null));
        }

        public Task<ActrDiscoveryAssurance> DetailAsync(ActrDiscoverySnapshot snapshot, string actrId, string digest,
            CancellationToken cancellation)
        {
            DetailCalls++;
            return Task.FromResult(new ActrDiscoveryAssurance(JsonSerializer.Serialize(new { actrId, stateDigestHex = digest }), null));
        }
    }
}
