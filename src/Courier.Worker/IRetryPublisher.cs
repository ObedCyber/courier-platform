using RabbitMQ.Client.Events;

namespace Courier.Worker;

public interface IRetryPublisher
{
    Task<RetryPublishResult> PublishRetryAsync(
        BasicDeliverEventArgs delivery,
        CancellationToken cancellationToken);
}

public enum RetryPublishResult
{
    Scheduled,
    RetryLimitReached,
    InvalidMessage,
    PublishFailed
}
