using System;

namespace AdaskoTheBeAsT.Hare.Amqp.Management;

/// <summary>Builds the paths of the management interface.</summary>
internal static class ManagementPath
{
    public const string AuthTokens = "/auth/tokens";
    public const string Bindings = "/bindings";

    public static string Queue(string queue) => $"/queues/{Encode(queue)}";

    public static string QueueMessages(string queue) => $"/queues/{Encode(queue)}/messages";

    public static string Exchange(string exchange) => $"/exchanges/{Encode(exchange)}";

    /// <summary>Returns the path of a binding without arguments.</summary>
    public static string Binding(
        string source,
        string destinationKey,
        string destination,
        string bindingKey) =>
        $"/bindings/src={Encode(source)};{destinationKey}={Encode(destination)};key={Encode(bindingKey)};args=";

    /// <summary>Returns the path that lists the bindings that differ only in their arguments.</summary>
    public static string FindBindings(
        string source,
        string destinationKey,
        string destination,
        string bindingKey) =>
        $"/bindings?src={Encode(source)}&{destinationKey}={Encode(destination)}&key={Encode(bindingKey)}";

    /// <summary>Encodes every character that RFC 3986 does not list as unreserved.</summary>
    private static string Encode(string value) => Uri.EscapeDataString(value);
}
