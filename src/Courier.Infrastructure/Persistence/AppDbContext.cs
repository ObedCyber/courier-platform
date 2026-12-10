using Courier.Infrastructure.Persistence.Entities;
using Microsoft.EntityFrameworkCore;

namespace Courier.Infrastructure.Persistence;

public class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
{
    public DbSet<ProcessedMessage> ProcessedMessages { get; set; }
    public DbSet<OutboxMessage> OutboxMessages { get; set; }
    public DbSet<Report> Reports { get; set; }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ProcessedMessage>()
            .HasKey(message => new { message.MessageId, message.Consumer });
        modelBuilder.Entity<OutboxMessage>(entity =>
        {
            entity.HasKey(x => x.Id);
            entity.Property(x => x.Type).IsRequired();
            entity.Property(x => x.Payload)
                .IsRequired();
            entity.Property(x => x.MessageStatus)
                .HasConversion<string>()
                .HasDefaultValue(Courier.Contracts.Enums.MessageStatus.Pending);
            entity.HasIndex(x => new { x.MessageStatus, x.NextAttemptAt, x.CreatedAt });
        });
        modelBuilder.Entity<Report>(entity =>
        {
            entity.HasKey(x => x.Id);

            entity.Property(x => x.Type)
                .IsRequired()
                .HasMaxLength(100);

            entity.Property(x => x.CorrelationId)
                .IsRequired();

            entity.Property(x => x.Status)
                .HasConversion<string>();
        });

    }
}