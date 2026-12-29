namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Declares, reads and deletes queues, exchanges and bindings.</summary>
public interface IAmqpManagement
    : IAmqpQueueManagement,
        IAmqpExchangeManagement,
        IAmqpBindingManagement;
