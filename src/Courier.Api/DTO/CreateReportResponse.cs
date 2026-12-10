namespace Courier.Api.DTO;

public sealed class CreateReportResponse
{
    public Guid ReportId { get; set; }

    public string Status { get; set; } = null!;

    public string PollUrl { get; set; } = null!;
}
