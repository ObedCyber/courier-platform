using System.ComponentModel.DataAnnotations;
using Courier.Contracts.Enums;

namespace Courier.Infrastructure.Persistence.Entities;

public class OutboxMessage
{
    [Key]
    public Guid Id {get; set;}

    public string Type {get; set;} = string.Empty;
    public string Payload {get; set;}= string.Empty;
    public MessageStatus MessageStatus { get; set; } = MessageStatus.Pending;

    [Required]
    public string CorrelationId {get; set;} = string.Empty;
    public DateTime CreatedAt {get; set;} = DateTime.UtcNow;
    public DateTime? SentAt {get; set;} = null;
    public DateTime? UpdatedAt {get; set;}
    public string? FailureReason { get; set; }
    public DateTime? FailedAt {get; set;} = null;
    public int AttemptCount {get; set;}
    public DateTime? NextAttemptAt {get; set;}
}