using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Security;

public sealed class CredentialsProviderExtensionsTest
{
    [Fact]
    public async Task ReturnsWhatTheProviderAnswersAsync()
    {
        var credentials = new HareCredentials("user", "secret");

        var result = await new StaticCredentialsProvider(credentials)
            .WaitForCredentialsAsync(TestContext.Current.CancellationToken);

        result.Should().BeSameAs(credentials);
    }

    [Fact]
    public async Task StopsWaitingForAProviderThatIgnoresTheTokenAsync()
    {
        using var stop = new CancellationTokenSource();
        var waiting = new HangingCredentialsProvider().WaitForCredentialsAsync(stop.Token);
        waiting.IsCompleted.Should().BeFalse();

        await stop.CancelAsync();

        await FluentActions.Awaiting(() => waiting.WaitAsync(TimeSpan.FromSeconds(10), CancellationToken.None))
            .Should()
            .ThrowAsync<OperationCanceledException>();
    }
}
