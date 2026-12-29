using System.Diagnostics.CodeAnalysis;

[assembly: SuppressMessage(
    "Usage",
    "xUnit1069:Tests with a Timeout should use the cancellation token",
    Justification = "The timeout is a safety net against a hang, and a test that reaches it has failed already.")]
