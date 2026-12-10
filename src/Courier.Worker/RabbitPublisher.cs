using System.Text;
using Courier.Contracts.Constants;
using Courier.Contracts.Messages;
using Courier.Infrastructure.Persistence.Entities;
using Courier.Infrastructure.RabbitMQ;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Courier.Worker;

public sealed class RabbitPublisher : IRabbitPublisher, IAsyncDisposable
{
    private readonly IChannel _channel;
    private readonly ILogger<RabbitPublisher> _logger;
    private const ushort MaxOutstandingConfirms = 1000;
    private static readonly TimeSpan PublishConfirmTimeout = TimeSpan.FromSeconds(30);

    public RabbitPublisher(IConnection connection, ILogger<RabbitPublisher> logger)
    {
        var channelOpts = new CreateChannelOptions(
            publisherConfirmationsEnabled: true,
            publisherConfirmationTrackingEnabled: true,
            outstandingPublisherConfirmationsRateLimiter:
                new ThrottlingRateLimiter(MaxOutstandingConfirms));

        _logger = logger;
        _channel = connection.CreateChannelAsync(channelOpts).GetAwaiter().GetResult();
    }

    public async Task<bool> PublishAsync(
        OutboxMessage message,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        var properties = new BasicProperties
        {
            Persistent = true,
            MessageId = message.Id.ToString(),
            CorrelationId = message.CorrelationId,
            Type = message.Type,
            Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds()),
            Headers = new Dictionary<string, object?>
            {
                [MessageHeaders.Attempt] = 0,
                [MessageHeaders.SchemaVersion] = 1
            }
        };

        try
        {
            using var publishCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            publishCancellation.CancelAfter(PublishConfirmTimeout);

            await _channel.BasicPublishAsync(
                exchange: RabbitTopology.MainExchange,
                routingKey: ResolveRoutingKey(message.Type),
                mandatory: true,
                basicProperties: properties,
                body: Encoding.UTF8.GetBytes(message.Payload),
                cancellationToken: publishCancellation.Token);

            return true;
        }
        catch (PublishException ex)
        {
            _logger.LogWarning(
                ex,
                "RabbitMQ rejected or did not confirm outbox message {MessageId}",
                message.Id);
            return false;
        }
    }

    public ValueTask DisposeAsync() => _channel.DisposeAsync();

    private static string ResolveRoutingKey(string messageType)
    {
        return messageType switch
        {
            nameof(GenerateReportMessage) => RabbitTopology.ReportsGenerateQueue,
            nameof(SendEmailMessage) => RabbitTopology.EmailsSendQueue,
            _ => throw new UnsupportedOutboxMessageTypeException(messageType)
        };
    }
}