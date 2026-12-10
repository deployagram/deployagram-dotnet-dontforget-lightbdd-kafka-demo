using Xunit;

namespace DontForget.Tests;

/// <summary>Starts Deployagram, then Kafka and the Schema Registry, once for the test run, and stops them at the end.</summary>
public sealed class TestRun : IAsyncLifetime
{
    public DontForgetRunFixture Run { get; } = new DontForgetRunFixture();

    public ValueTask InitializeAsync() => new(Run.InitializeAsync());

    public ValueTask DisposeAsync() => new(Run.DisposeAsync());
}
