namespace Courier.Infrastructure.Persistence.Entities;

using System.ComponentModel.DataAnnotations;
using Courier.Contracts.Enums;

public class Report
{
    [Key]
    public Guid Id {get; set;}

    [Required]
    public string Type {get; set;} = string.Empty;

    [Required]
    public ReportStatus Status {get; set;}

    public string ResultPath {get; set;} = string.Empty;
    public string Error {get; set;} = string.Empty;
    [Required]
    public string CorrelationId {get; set;} = string.Empty;

    public DateTime CreatedAt {get; set;}
    public DateTime UpdatedAt {get; set;}


}