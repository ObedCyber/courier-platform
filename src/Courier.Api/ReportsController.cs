using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Courier.Api.DTO;
using Courier.Infrastructure.Persistence;
using Courier.Infrastructure.Persistence.Entities;
using Courier.Contracts.Enums;
using Courier.Contracts.Messages;
using System.Text.Json;

namespace Courier.Api
{
    [Route("api/[controller]")]
    [ApiController]
    public class ReportsController : ControllerBase
    {
        private readonly AppDbContext _dbContext;

        public ReportsController(AppDbContext dbContext)
        {
            _dbContext = dbContext;
        }

        [HttpPost]
        public async Task<IActionResult> Create(CreateReportRequest request, CancellationToken cancellationToken)
        {
            var correlationId = HttpContext.TraceIdentifier;

            var report = new Report
            {
                Id = Guid.NewGuid(),
                Type = request.Type,
                Status = ReportStatus.Pending,
                CorrelationId = correlationId,
                CreatedAt = DateTime.UtcNow
            };
            var generateReportMessage = new GenerateReportMessage(report.Id);

            var outboxMessage = new OutboxMessage
            {
                Id = Guid.NewGuid(),
                Type = nameof(GenerateReportMessage),
                CorrelationId = correlationId,
                Payload = JsonSerializer.Serialize(generateReportMessage),
                CreatedAt = DateTime.UtcNow,
                MessageStatus = MessageStatus.Pending
            };

            await using var transaction = await _dbContext.Database.BeginTransactionAsync(cancellationToken);
            _dbContext.Reports.Add(report);
            _dbContext.OutboxMessages.Add(outboxMessage);
            await _dbContext.SaveChangesAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);

            var response = new CreateReportResponse
            {
                ReportId = report.Id,
                Status = report.Status.ToString(),
                PollUrl = $"/reports/{report.Id}"
            };
            return Accepted(response);
        }
    }
}
