using System.Text.Json;
using Courier.Contracts.Enums;
using Courier.Contracts.Messages;
using Courier.Infrastructure.Persistence;
using Courier.Infrastructure.Persistence.Entities;
using Courier.Infrastructure.RabbitMQ;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Courier.Worker;

public sealed class SendEmailConsumer(
    IConnection connection,
    IServiceScopeFactory scopeFactory,
    IRetryPublisher retryPublisher,
    ILogger<SendEmailConsumer> logger) : BackgroundService
{
    public const string ConsumerName = nameof(SendEmailConsumer);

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
            queue: RabbitTopology.EmailsSendQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Disposing the channel requeues any unacknowledged deliveries.
        }
    }

    private async Task HandleDeliveryAsync(
        IChannel channel,
        BasicDeliverEventArgs delivery,
        CancellationToken cancellationToken)
    {
        SendEmailMessage message;

        try
        {
            message = JsonSerializer.Deserialize<SendEmailMessage>(delivery.Body.Span)
                ?? throw new JsonException("Message body was null.");

            if (message.ReportId == Guid.Empty)
            {
                throw new JsonException("ReportId was empty.");
            }
        }
        catch (JsonException ex)
        {
            logger.LogWarning(ex, "Invalid email message; sending it to the DLQ");
            await channel.BasicNackAsync(
                delivery.DeliveryTag,
                multiple: false,
                requeue: false,
                cancellationToken);
            return;
        }

        try
        {
            await ProcessEmailAsync(delivery, message, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (JsonException ex)
        {
            logger.LogWarning(ex, "Invalid email message; sending it to the DLQ");
            await channel.BasicNackAsync(
                delivery.DeliveryTag,
                multiple: false,
                requeue: false,
                cancellationToken);
            return;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to send email for report {ReportId}", message.ReportId);
            await RetryDeliveryHandler.HandleTransientFailureAsync(
                channel,
                delivery,
                retryPublisher,
                logger,
                "Email",
                cancellationToken);
            return;
        }

        await channel.BasicAckAsync(
            delivery.DeliveryTag,
            multiple: false,
            cancellationToken);
    }

    private async Task ProcessEmailAsync(
        BasicDeliverEventArgs delivery,
        SendEmailMessage message,
        CancellationToken cancellationToken)
    {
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
        var dbContext = scope.ServiceProvider.GetRequiredService<AppDbContext>();

        var isProcessed = await dbContext.ProcessedMessages.AnyAsync(
            processed => processed.MessageId == messageId
                && processed.Consumer == ConsumerName,
            cancellationToken);
        if (isProcessed)
        {
            logger.LogInformation(
                "Email message {MessageId} was already processed",
                messageId);
            return;
        }

        var report = await dbContext.Reports.FindAsync([message.ReportId], cancellationToken);
        if (report is null)
        {
            logger.LogWarning(
                "Report {ReportId} was not found; acknowledging email message {MessageId}",
                message.ReportId,
                messageId);
            return;
        }

        await using var transaction =
            await dbContext.Database.BeginTransactionAsync(cancellationToken);

        report.Status = ReportStatus.Completed;
        report.UpdatedAt = DateTime.UtcNow;
        dbContext.ProcessedMessages.Add(new ProcessedMessage
        {
            MessageId = messageId,
            Consumer = ConsumerName,
            ProcessedAt = DateTime.UtcNow
        });

        await dbContext.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);

        logger.LogInformation(
            "Email notification sent (simulated) for report {ReportId}; CorrelationId: {CorrelationId}",
            message.ReportId,
            correlationId);
    }
}
