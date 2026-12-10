using Courier.Infrastructure.Persistence;
using Courier.Infrastructure.RabbitMQ;
using Courier.Worker;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;

var builder = Host.CreateApplicationBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("DefaultConnection")
    ?? throw new InvalidOperationException(
        "Configuration 'ConnectionStrings:DefaultConnection' is required.");
var rabbitMqSettings = builder.Configuration.GetSection("RabbitMQ");
var connectionFactory = new ConnectionFactory
{
    HostName = rabbitMqSettings["Host"] ?? "localhost",
    Port = rabbitMqSettings.GetValue<int?>("Port") ?? 5672,
    UserName = rabbitMqSettings["Username"] ?? "admin",
    Password = rabbitMqSettings["Password"]
        ?? throw new InvalidOperationException("Configuration 'RabbitMQ:Password' is required.")
};

builder.Services.AddDbContext<AppDbContext>(options => options.UseNpgsql(connectionString));
builder.Services.AddSingleton<IConnection>(
    _ => connectionFactory.CreateConnectionAsync().GetAwaiter().GetResult());
builder.Services.AddSingleton<IRabbitPublisher, RabbitPublisher>();
builder.Services.AddHostedService<RabbitTopologyHostedService>();
builder.Services.AddHostedService<OutboxRelay>();

await builder.Build().RunAsync();
