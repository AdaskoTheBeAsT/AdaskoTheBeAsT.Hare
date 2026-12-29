namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The AMQP 1.0 error conditions that this library treats in a special way.</summary>
internal static class ErrorCondition
{
    public const string NotImplemented = "amqp:not-implemented";
    public const string TransactionUnknownId = "amqp:transaction:unknown-id";
    public const string TransactionRollback = "amqp:transaction:rollback";
    public const string TransactionTimeout = "amqp:transaction:timeout";

    /// <summary>
    /// Returns whether repeating the operation later can succeed. A deleted resource counts, because attaching again
    /// tells whether it is really gone.
    /// </summary>
    public static bool IsTransient(string condition) =>
        condition is "amqp:internal-error"
            or "amqp:resource-limit-exceeded"
            or "amqp:resource-locked"
            or "amqp:resource-deleted"
            or "amqp:connection:forced"
            or "amqp:connection:redirect"
            or "amqp:link:detach-forced"
            or "amqp:link:redirect"
            or "amqp:link:stolen"
            or "amqp:session:errant-link"
            or "amqp:session:unattached-handle"
            or "amqp:session:window-violation";
}
