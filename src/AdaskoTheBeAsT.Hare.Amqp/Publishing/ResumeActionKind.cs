namespace AdaskoTheBeAsT.Hare.Amqp.Publishing;

/// <summary>The kind of transfer required to reconcile an unsettled sender delivery during AMQP 1.0 link recovery.</summary>
internal enum ResumeActionKind
{
    SettleOnly = 0,
    Resume = 1,
    Resend = 2,
}
