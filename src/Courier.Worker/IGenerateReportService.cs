using Courier.Contracts.Messages;

namespace Courier.Worker;

public interface IGenerateReportService
{
    Task<GenerateReportResponse> ProcessAsync(
        GenerateReportMessage message,
        Guid messageId,
        string correlationId,
        string consumer,
        CancellationToken cancellationToken);
}

public sealed class GenerateReportResponse
{
    public bool Success { get; init; }
    public ResponseType Type { get; init; }
    public string Message { get; init; } = string.Empty;
}

public enum ResponseType
{
    ReportNotFound,
    ReportGenerated,
    AlreadyProcessed
}