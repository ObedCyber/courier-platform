using System.Text.Json;
using Courier.Contracts.Messages;
using Courier.Infrastructure.RabbitMQ;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Courier.Worker;

public sealed class GenerateReportConsumer(
    IConnection connection,
    IServiceScopeFactory scopeFactory,
    IRetryPublisher retryPublisher,
    ILogger<GenerateReportConsumer> logger) : BackgroundService
{
    public const string ConsumerName = nameof(GenerateReportConsumer);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await using var channel =
            await connection.CreateChannelAsync(cancellationToken: stoppingToken);

        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 5,
            global: false,
            cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, delivery) =>
            HandleDeliveryAsync(channel, delivery, stoppingToken);

        await channel.BasicConsumeAsync(
            queue: RabbitTopology.ReportsGenerateQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        try
        {
            // tell the consumer hosted-service to be active indefinately
            await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Normal hosted-service shutdown; disposing the channel requeues any unacked deliveries.
        }
    }

    private async Task HandleDeliveryAsync(
        IChannel channel,
        BasicDeliverEventArgs delivery,
        CancellationToken cancellationToken)
    {
        GenerateReportMessage message;

        try
        {
            message = JsonSerializer.Deserialize<GenerateReportMessage>(
                delivery.Body.Span)
                ?? throw new JsonException("Message body was null.");

            if (message.ReportId == Guid.Empty)
            {
                throw new JsonException("ReportId was empty.");
            }
        }
        catch (JsonException ex)
        {
            logger.LogWarning(ex, "Invalid report message; sending it to the DLQ");
            await channel.BasicNackAsync(
                delivery.DeliveryTag,
                multiple: false,
                requeue: false,
                cancellationToken);
            return;
        }

        GenerateReportResponse result;
        try
        {
            result = await ProcessReportAsync(delivery, message, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (JsonException ex)
        {
            logger.LogWarning(ex, "Invalid report message; sending it to the DLQ");
            await channel.BasicNackAsync(
                delivery.DeliveryTag,
                multiple: false,
                requeue: false,
                cancellationToken);
            return;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to process report {ReportId}", message.ReportId);
            await RetryDeliveryHandler.HandleTransientFailureAsync(
                channel,
                delivery,
                retryPublisher,
                logger,
                "Report",
                cancellationToken);
            return;
        }

        if (result.Success || result.Type == ResponseType.ReportNotFound)
        {
            logger.LogInformation(
                "Acknowledging report message for {ReportId}: {ResponseType}",
                message.ReportId,
                result.Type);
            await channel.BasicAckAsync(
                delivery.DeliveryTag,
                multiple: false,
                cancellationToken);
            return;
        }

        logger.LogWarning(
            "Rejecting report message for {ReportId}: {ResponseType} - {Message}",
            message.ReportId,
            result.Type,
            result.Message);
        await channel.BasicNackAsync(
            delivery.DeliveryTag,
            multiple: false,
            requeue: false,
            cancellationToken);
    }

    private async Task<GenerateReportResponse> ProcessReportAsync(
        BasicDeliverEventArgs delivery,
        GenerateReportMessage message,
        CancellationToken cancellationToken)
    {
        logger.LogInformation("Processing report {ReportId}", message.ReportId);

        if (!Guid.TryParse(delivery.BasicProperties.MessageId, out var messageId))
        {
            throw new JsonException("RabbitMQ MessageId was missing or invalid.");
        }

        var correlationId = delivery.BasicProperties.CorrelationId;
        if (string.IsNullOrWhiteSpace(correlationId))
        {
            throw new JsonException("RabbitMQ CorrelationId was missing.");
        }

        using var scope = scopeFactory.CreateScope();
        var service = scope.ServiceProvider.GetRequiredService<IGenerateReportService>();
        var response = await service.ProcessAsync(
            message,
            messageId,
            correlationId,
            ConsumerName,
            cancellationToken);

        logger.LogInformation(
            "Report {ReportId} generation returned: {ResponseType}",
            message.ReportId,
            response.Type);
        return response;
    }
}