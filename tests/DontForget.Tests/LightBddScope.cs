using LightBDD.XUnit3;
using Xunit.v3;
using Xunit;

// Initializes LightBDD for the test run. The Kafka containers are started separately, by TestRun.
[assembly: TestPipelineStartup(typeof(DontForget.Tests.DontForgetLightBddScope))]

namespace DontForget.Tests;

public sealed class DontForgetLightBddScope : LightBddScope
{
}
