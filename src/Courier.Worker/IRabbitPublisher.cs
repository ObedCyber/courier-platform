using Courier.Infrastructure.Persistence.Entities;

namespace Courier.Worker;

public interface IRabbitPublisher
{
    Task<bool> PublishAsync(
        OutboxMessage message,
        CancellationToken cancellationToken);
}

public sealed class UnsupportedOutboxMessageTypeException(string messageType)
    : Exception($"Unknown outbox message type: {messageType}");
