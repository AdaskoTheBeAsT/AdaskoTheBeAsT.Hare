using System.Text;
using AdaskoTheBeAsT.Hare.Core.Security;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Security;

public sealed class SaslMechanismsTest
{
    [Fact]
    public void PlainResponseSeparatesUserAndPassword()
    {
        var response = new PlainSaslMechanism().CreateInitialResponse(new HareCredentials("zażółć", "p:w"));

        Encoding.UTF8.GetString(response).Should().Be("\0zażółć\0p:w");
    }

    [Fact]
    public void SelectsTheFirstConfiguredMechanismByItsWholeName()
    {
        ISaslMechanism[] configured = [new ExternalSaslMechanism(), new PlainSaslMechanism()];

        SaslMechanisms.Select(configured, ["PLAIN", "AMQPLAIN"]).Name.Should().Be("PLAIN");
        SaslMechanisms.Select(configured, ["PLAIN", "EXTERNAL"]).Name.Should().Be("EXTERNAL");
        FluentActions.Invoking(() => SaslMechanisms.Select(configured, ["AMQPLAIN"]))
            .Should()
            .Throw<AuthenticationFailedException>();
    }

    [Fact]
    public void CredentialsDoNotPrintTheSecret() =>
        new HareCredentials("user", "secret").ToString().Should().Be("user");
}
