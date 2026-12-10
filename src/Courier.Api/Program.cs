using Courier.Infrastructure.RabbitMQ;
using Courier.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddControllers();

var rabbitMqSettings = builder.Configuration.GetSection("RabbitMQ");
var rabbitMqConnectionFactory = new ConnectionFactory
{
    HostName = rabbitMqSettings["Host"]
        ?? throw new InvalidOperationException("Configuration 'RabbitMQ:Host' is required."),
    Port = rabbitMqSettings.GetValue<int?>("Port") ?? 5672,
    UserName = rabbitMqSettings["Username"]
        ?? throw new InvalidOperationException("Configuration 'RabbitMQ:Username' is required."),
    Password = rabbitMqSettings["Password"]
        ?? throw new InvalidOperationException("Configuration 'RabbitMQ:Password' is required.")
};

builder.Services.AddOpenApi();
builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("DefaultConnection")));

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseHttpsRedirection();

var summaries = new[]
{
    "Freezing", "Bracing", "Chilly", "Cool", "Mild", "Warm", "Balmy", "Hot", "Sweltering", "Scorching"
};

app.MapGet("/weatherforecast", () =>
{
    var forecast = Enumerable.Range(1, 5).Select(index =>
        new WeatherForecast
        (
            DateOnly.FromDateTime(DateTime.Now.AddDays(index)),
            Random.Shared.Next(-20, 55),
            summaries[Random.Shared.Next(summaries.Length)]
        ))
        .ToArray();
    return forecast;
})
.WithName("GetWeatherForecast");
app.MapControllers();

await using (var connection = await rabbitMqConnectionFactory.CreateConnectionAsync())
{
    await using var channel = await connection.CreateChannelAsync();
    await TopologyInstaller.InstallAsync(channel);
}

await app.RunAsync();

record WeatherForecast(DateOnly Date, int TemperatureC, string? Summary)
{
    public int TemperatureF => 32 + (int)(TemperatureC / 0.5556);
}
