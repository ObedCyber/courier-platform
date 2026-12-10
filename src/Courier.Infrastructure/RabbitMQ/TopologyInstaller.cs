using RabbitMQ.Client;

namespace Courier.Infrastructure.RabbitMQ;

public static class TopologyInstaller
{
    public static async Task InstallAsync(
        IChannel channel,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(channel);

        await channel.ExchangeDeclareAsync(
            RabbitTopology.MainExchange,
            ExchangeType.Direct,
            durable: true,
            cancellationToken: cancellationToken);

        await channel.ExchangeDeclareAsync(
            RabbitTopology.RetryExchange,
            ExchangeType.Direct,
            durable: true,
            cancellationToken: cancellationToken);

        await channel.ExchangeDeclareAsync(
            RabbitTopology.DeadLetterExchange,
            ExchangeType.Direct,
            durable: true,
            cancellationToken: cancellationToken);

        await DeclareMainQueueAsync(
            channel,
            RabbitTopology.ReportsGenerateQueue,
            RabbitTopology.ReportsGenerateDlq,
            cancellationToken);

        await DeclareMainQueueAsync(
            channel,
            RabbitTopology.EmailsSendQueue,
            RabbitTopology.EmailsSendDlq,
            cancellationToken);

        await DeclareRetryQueueAsync(
            channel,
            RabbitTopology.ReportsGenerateRetry5s,
            RabbitTopology.ReportsGenerateRetry5sRoutingKey,
            RabbitTopology.ReportsGenerateQueue,
            RabbitTopology.Retry5SecondsMs,
            cancellationToken);

        await DeclareRetryQueueAsync(
            channel,
            RabbitTopology.ReportsGenerateRetry30s,
            RabbitTopology.ReportsGenerateRetry30sRoutingKey,
            RabbitTopology.ReportsGenerateQueue,
            RabbitTopology.Retry30SecondsMs,
            cancellationToken);

        await DeclareRetryQueueAsync(
            channel,
            RabbitTopology.ReportsGenerateRetry5m,
            RabbitTopology.ReportsGenerateRetry5mRoutingKey,
            RabbitTopology.ReportsGenerateQueue,
            RabbitTopology.Retry5MinutesMs,
            cancellationToken);

        await DeclareRetryQueueAsync(
            channel,
            RabbitTopology.EmailsSendRetry5s,
            RabbitTopology.EmailsSendRetry5sRoutingKey,
            RabbitTopology.EmailsSendQueue,
            RabbitTopology.Retry5SecondsMs,
            cancellationToken);

        await DeclareRetryQueueAsync(
            channel,
            RabbitTopology.EmailsSendRetry30s,
            RabbitTopology.EmailsSendRetry30sRoutingKey,
            RabbitTopology.EmailsSendQueue,
            RabbitTopology.Retry30SecondsMs,
            cancellationToken);

        await DeclareRetryQueueAsync(
            channel,
            RabbitTopology.EmailsSendRetry5m,
            RabbitTopology.EmailsSendRetry5mRoutingKey,
            RabbitTopology.EmailsSendQueue,
            RabbitTopology.Retry5MinutesMs,
            cancellationToken);

        await DeclareDeadLetterQueueAsync(
            channel,
            RabbitTopology.ReportsGenerateDlq,
            cancellationToken);

        await DeclareDeadLetterQueueAsync(
            channel,
            RabbitTopology.EmailsSendDlq,
            cancellationToken);
    }

    private static async Task DeclareMainQueueAsync(
        IChannel channel,
        string queueName,
        string deadLetterQueueName,
        CancellationToken cancellationToken)
    {
        var arguments = new Dictionary<string, object?>
        {
            ["x-dead-letter-exchange"] = RabbitTopology.DeadLetterExchange,
            ["x-dead-letter-routing-key"] = deadLetterQueueName
        };

        await channel.QueueDeclareAsync(
            queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: arguments,
            cancellationToken: cancellationToken);

        await channel.QueueBindAsync(
            queueName,
            RabbitTopology.MainExchange,
            queueName,
            cancellationToken: cancellationToken);
    }

    private static async Task DeclareRetryQueueAsync(
        IChannel channel,
        string queueName,
        string routingKey,
        string mainQueueName,
        int ttlMilliseconds,
        CancellationToken cancellationToken)
    {
        var arguments = new Dictionary<string, object?>
        {
            ["x-message-ttl"] = ttlMilliseconds,
            ["x-dead-letter-exchange"] = RabbitTopology.MainExchange,
            ["x-dead-letter-routing-key"] = mainQueueName
        };

        await channel.QueueDeclareAsync(
            queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: arguments,
            cancellationToken: cancellationToken);

        await channel.QueueBindAsync(
            queueName,
            RabbitTopology.RetryExchange,
            routingKey,
            cancellationToken: cancellationToken);
    }

    private static async Task DeclareDeadLetterQueueAsync(
        IChannel channel,
        string queueName,
        CancellationToken cancellationToken)
    {
        await channel.QueueDeclareAsync(
            queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            cancellationToken: cancellationToken);

        await channel.QueueBindAsync(
            queueName,
            RabbitTopology.DeadLetterExchange,
            queueName,
            cancellationToken: cancellationToken);
    }
}