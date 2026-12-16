using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Courier.Worker;

internal static class RetryDeliveryHandler
{
    public static async Task HandleTransientFailureAsync(
        IChannel consumerChannel,
        BasicDeliverEventArgs delivery,
        IRetryPublisher retryPublisher,
        ILogger logger,
        string messageType,
        CancellationToken cancellationToken)
    {
        RetryPublishResult result;
        try
        {
            result = await retryPublisher.PublishRetryAsync(delivery, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogError(
                ex,
                "Could not publish {MessageType} message {MessageId} for retry; requeuing original",
                messageType,
                delivery.BasicProperties.MessageId);
            await consumerChannel.BasicNackAsync(
                delivery.DeliveryTag,
                multiple: false,
                requeue: true,
                cancellationToken);
            return;
        }

        switch (result)
        {
            case RetryPublishResult.Scheduled:
                await consumerChannel.BasicAckAsync(
                    delivery.DeliveryTag,
                    multiple: false,
                    cancellationToken);
                break;
            case RetryPublishResult.RetryLimitReached:
                logger.LogWarning(
                    "{MessageType} message {MessageId} exhausted its retries; sending it to the DLQ",
                    messageType,
                    delivery.BasicProperties.MessageId);
                await consumerChannel.BasicNackAsync(
                    delivery.DeliveryTag,
                    multiple: false,
                    requeue: false,
                    cancellationToken);
                break;
            case RetryPublishResult.InvalidMessage:
                logger.LogWarning(
                    "{MessageType} message {MessageId} has invalid retry metadata; sending it to the DLQ",
                    messageType,
                    delivery.BasicProperties.MessageId);
                await consumerChannel.BasicNackAsync(
                    delivery.DeliveryTag,
                    multiple: false,
                    requeue: false,
                    cancellationToken);
                break;
            case RetryPublishResult.PublishFailed:
                await consumerChannel.BasicNackAsync(
                    delivery.DeliveryTag,
                    multiple: false,
                    requeue: true,
                    cancellationToken);
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(result), result, null);
        }
    }
}
