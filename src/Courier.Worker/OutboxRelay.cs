using Courier.Contracts.Enums;
using Courier.Infrastructure.Persistence;
using Courier.Infrastructure.Persistence.Entities;
using Microsoft.EntityFrameworkCore;

namespace Courier.Worker;

public sealed class OutboxRelay(
    IServiceScopeFactory scopeFactory,
    IRabbitPublisher publisher,
    ILogger<OutboxRelay> logger) : BackgroundService
{
    private const int BatchSize = 5;
    private const int MaxRetryCount = 5;
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(2);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ProcessBatchAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Outbox relay batch failed");
            }

            try
            {
                await Task.Delay(PollInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    private async Task ProcessBatchAsync(CancellationToken cancellationToken)
    {
        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

        for (var i = 0; i < BatchSize; i++)
        {
            var now = DateTime.UtcNow;
            await using var transaction =
                await db.Database.BeginTransactionAsync(cancellationToken);

            var messages = await db.OutboxMessages
                .FromSqlInterpolated($"""
                    SELECT * FROM "OutboxMessages"
                    WHERE "MessageStatus" = {MessageStatus.Pending.ToString()}
                      AND ("NextAttemptAt" IS NULL OR "NextAttemptAt" <= {now})
                    ORDER BY "CreatedAt"
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                    """)
                .ToListAsync(cancellationToken);
            var message = messages.SingleOrDefault();

            if (message is null)
            {
                await transaction.CommitAsync(cancellationToken);
                break;
            }

            try
            {
                var published = await publisher.PublishAsync(message, cancellationToken);
                if (published)
                {
                    MarkSent(message, DateTime.UtcNow);
                }
                else
                {
                    ScheduleRetry(message, "RabbitMQ did not confirm the publish.", DateTime.UtcNow);
                }
            }
            catch (UnsupportedOutboxMessageTypeException ex)
            {
                MarkFailed(message, ex.Message, DateTime.UtcNow);
                logger.LogError(ex, "Marking outbox message {MessageId} as failed", message.Id);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                ScheduleRetry(message, ex.Message, DateTime.UtcNow);
                logger.LogWarning(
                    ex,
                    "Outbox message {MessageId} publish failed; it will be retried",
                    message.Id);
            }

            await db.SaveChangesAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }
    }

    private static void MarkSent(OutboxMessage message, DateTime now)
    {
        message.MessageStatus = MessageStatus.Sent;
        message.SentAt = now;
        message.UpdatedAt = now;
        message.FailureReason = null;
        message.FailedAt = null;
        message.NextAttemptAt = null;
    }

    private static void MarkFailed(OutboxMessage message, string reason, DateTime now)
    {
        message.MessageStatus = MessageStatus.Failed;
        message.FailureReason = reason;
        message.FailedAt = now;
        message.UpdatedAt = now;
        message.NextAttemptAt = null;
    }

    private static void ScheduleRetry(OutboxMessage message, string reason, DateTime now)
    {
        message.AttemptCount++;
        message.FailureReason = reason;
        message.UpdatedAt = now;

        if (message.AttemptCount >= MaxRetryCount)
        {
            MarkFailed(message, reason, now);
            return;
        }

        var delay = message.AttemptCount switch
        {
            1 => TimeSpan.FromSeconds(5),
            2 => TimeSpan.FromSeconds(30),
            _ => TimeSpan.FromMinutes(5)
        };

        message.MessageStatus = MessageStatus.Pending;
        message.NextAttemptAt = now.Add(delay);
    }
}
