using System.Text.Json;
using Courier.Contracts.Enums;
using Courier.Contracts.Messages;
using Courier.Infrastructure.Persistence;
using Courier.Infrastructure.Persistence.Entities;
using Microsoft.EntityFrameworkCore;

namespace Courier.Worker.Services;

public sealed class GenerateReportService : IGenerateReportService
{
    private static readonly TimeSpan GenerationDelay = TimeSpan.FromSeconds(30);
    private readonly AppDbContext _dbContext;

    public GenerateReportService(AppDbContext dbContext)
    {
        _dbContext = dbContext;
    }

    public async Task<GenerateReportResponse> ProcessAsync(
        GenerateReportMessage message,
        Guid messageId,
        string correlationId,
        string consumer,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(consumer);

        var report = await _dbContext.Reports
            .FindAsync([message.ReportId], cancellationToken);
        if (report is null)
        {
            return new GenerateReportResponse
            {
                Success = false,
                Type = ResponseType.ReportNotFound,
                Message = "Report does not exist in DB."
            };
        }

        var isProcessed = await _dbContext.ProcessedMessages.AnyAsync(
            processed => processed.MessageId == messageId
                && processed.Consumer == consumer,
            cancellationToken);
        if (isProcessed)
        {
            return new GenerateReportResponse
            {
                Success = true,
                Type = ResponseType.AlreadyProcessed,
                Message = "Message has already been processed."
            };
        }

        report.Status = ReportStatus.Generating;
        report.UpdatedAt = DateTime.UtcNow;
        await _dbContext.SaveChangesAsync(cancellationToken);

        await Task.Delay(GenerationDelay, cancellationToken);

        await using var transaction =
            await _dbContext.Database.BeginTransactionAsync(cancellationToken);

        report.Status = ReportStatus.Generated;
        report.UpdatedAt = DateTime.UtcNow;

        _dbContext.ProcessedMessages.Add(new ProcessedMessage
        {
            MessageId = messageId,
            Consumer = consumer,
            ProcessedAt = DateTime.UtcNow
        });

        _dbContext.OutboxMessages.Add(new OutboxMessage
        {
            Id = Guid.NewGuid(),
            Type = nameof(SendEmailMessage),
            CorrelationId = correlationId,
            Payload = JsonSerializer.Serialize(new SendEmailMessage(message.ReportId)),
            CreatedAt = DateTime.UtcNow,
            MessageStatus = MessageStatus.Pending
        });

        await _dbContext.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);

        return new GenerateReportResponse
        {
            Success = true,
            Type = ResponseType.ReportGenerated,
            Message = "Report generated successfully."
        };
    }
}
