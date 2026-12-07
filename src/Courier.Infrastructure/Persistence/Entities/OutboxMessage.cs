using System.ComponentModel.DataAnnotations;

namespace Courier.Infrastructure.Persistence.Entities;

public class OutboxMessage
{
    [Key]
    public Guid Id {get; set;}

    public string Type {get; set;} = string.Empty;
    public string Payload {get; set;}= string.Empty;
    [Required]
    public string CorrelationId {get; set;} = string.Empty;
    public DateTime CreatedAt {get; set;} = DateTime.UtcNow;
    public DateTime? SentAt {get; set;} = null;
    public DateTime? UpdatedAt {get; set;}




}