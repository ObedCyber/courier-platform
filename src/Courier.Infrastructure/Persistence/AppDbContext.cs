using Courier.Infrastructure.Persistence.Entities;
using Microsoft.EntityFrameworkCore;

namespace Courier.Infrastructure.Persistence;

public class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
{
    public DbSet<ProcessedMessage> ProcessedMessages {get; set;}
    public DbSet<OutboxMessage> OutboxMessages {get; set;}
    public DbSet<Report> Reports {get; set;}

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ProcessedMessage>()
            .HasKey(message => new { message.MessageId, message.Consumer });
    }
}