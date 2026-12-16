using Courier.Contracts.Constants;
using Courier.Infrastructure.RabbitMQ;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Courier.Worker;

public sealed class RetryPublisher : IRetryPublisher, IAsyncDisposable
{
    private const int MaxRetries = 3;
    private const ushort MaxOutstandingConfirms = 1000;
    private static readonly TimeSpan PublishConfirmTimeout = TimeSpan.FromSeconds(30);

    private readonly IChannel _channel;
    private readonly SemaphoreSlim _publishLock = new(1, 1);
    private readonly ILogger<RetryPublisher> _logger;

    public RetryPublisher(IConnection connection, ILogger<RetryPublisher> logger)
    {
        var channelOptions = new CreateChannelOptions(
            publisherConfirmationsEnabled: true,
            publisherConfirmationTrackingEnabled: true,
            outstandingPublisherConfirmationsRateLimiter:
                new ThrottlingRateLimiter(MaxOutstandingConfirms));

        _logger = logger;
        _channel = connection.CreateChannelAsync(channelOptions).GetAwaiter().GetResult();
    }

    public async Task<RetryPublishResult> PublishRetryAsync(
        BasicDeliverEventArgs delivery,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(delivery);

        var originalProperties = delivery.BasicProperties;
        var headers = originalProperties.Headers;
        // Get the current attempt count from delivery header
        if (!TryReadAttempt(headers, out var currentAttempt))
        {
            return RetryPublishResult.InvalidMessage;
        }
        // Return if current attempt is not more than Max retries
        if (currentAttempt >= MaxRetries)
        {
            return RetryPublishResult.RetryLimitReached;
        }
        // resolves the routing key based on the number of attempts
        var retryRoutingKey = ResolveRetryRoutingKey(delivery.RoutingKey, currentAttempt);
        if (retryRoutingKey is null)
        {
            return RetryPublishResult.InvalidMessage;
        }

        var updatedHeaders = new Dictionary<string, object?>();

        if (headers != null)
        {
            foreach (var header in headers)
            {
                updatedHeaders.Add(header.Key, header.Value);
            }
        }
        updatedHeaders[MessageHeaders.Attempt] = currentAttempt + 1;

        var retryProperties = new BasicProperties
        {
            Persistent = true,
            MessageId = originalProperties.MessageId,
            CorrelationId = originalProperties.CorrelationId,
            Type = originalProperties.Type,
            Timestamp = originalProperties.Timestamp,
            Headers = updatedHeaders
        };

        // create operational lock, so that operations run one at a time
        // ensures that only one operation at a time can publish through a shared RabbitMQ channel
        await _publishLock.WaitAsync(cancellationToken);
        try
        {
            // create a separate cancellation toke but linked to original one
            // ensures that publishing is stopped when application requests cancellation
            // and publishing timeout expires
            using var publishCancellation =
                CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            publishCancellation.CancelAfter(PublishConfirmTimeout);

            try
            {
                // publish to the retry exchange
                await _channel.BasicPublishAsync(
                    exchange: RabbitTopology.RetryExchange,
                    routingKey: retryRoutingKey,
                    mandatory: true,
                    basicProperties: retryProperties,
                    body: delivery.Body,
                    cancellationToken: publishCancellation.Token);

                return RetryPublishResult.Scheduled;
            }
            catch (PublishException ex)
            {
                _logger.LogWarning(
                    ex,
                    "RabbitMQ did not confirm retry for message {MessageId}",
                    originalProperties.MessageId);
                return RetryPublishResult.PublishFailed;
            }
        }
        // release operational lock
        finally
        {
            _publishLock.Release();
        }
    }

    public ValueTask DisposeAsync()
    {
        _publishLock.Dispose();
        return _channel.DisposeAsync();
    }

    private static bool TryReadAttempt(
        IDictionary<string, object?>? headers,
        out int attempt)
    {
        attempt = 0;
        if (headers is null || !headers.TryGetValue(MessageHeaders.Attempt, out var value))
        {
            return true;
        }

        switch (value)
        {
            case byte byteValue:
                attempt = byteValue;
                return true;
            case short shortValue when shortValue >= 0:
                attempt = shortValue;
                return true;
            case int intValue when intValue >= 0:
                attempt = intValue;
                return true;
            case long longValue when longValue >= 0 && longValue <= int.MaxValue:
                attempt = (int)longValue;
                return true;
            default:
                return false;
        }
    }

    private static string? ResolveRetryRoutingKey(string mainRoutingKey, int attempt)
    {
        return (mainRoutingKey, attempt) switch
        {
            (RabbitTopology.ReportsGenerateQueue, 0) => RabbitTopology.ReportsGenerateRetry5sRoutingKey,
            (RabbitTopology.ReportsGenerateQueue, 1) => RabbitTopology.ReportsGenerateRetry30sRoutingKey,
            (RabbitTopology.ReportsGenerateQueue, 2) => RabbitTopology.ReportsGenerateRetry5mRoutingKey,
            (RabbitTopology.EmailsSendQueue, 0) => RabbitTopology.EmailsSendRetry5sRoutingKey,
            (RabbitTopology.EmailsSendQueue, 1) => RabbitTopology.EmailsSendRetry30sRoutingKey,
            (RabbitTopology.EmailsSendQueue, 2) => RabbitTopology.EmailsSendRetry5mRoutingKey,
            (RabbitTopology.ReportsGenerateQueue, >= MaxRetries) => null,
            (RabbitTopology.EmailsSendQueue, >= MaxRetries) => null,
            _ => null
        };
    }
}
