using System.ComponentModel.DataAnnotations;

namespace Courier.Infrastructure.Persistence.Entities;

public class ProcessedMessage
{
    public Guid MessageId {get; set;}

    [Required]
    public string Consumer {get; set;} = null!;

    public DateTime ProcessedAt {get; set;}
}