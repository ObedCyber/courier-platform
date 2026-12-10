using Courier.Infrastructure.RabbitMQ;
using RabbitMQ.Client;

namespace Courier.Worker;

public sealed class RabbitTopologyHostedService(IConnection connection) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await using var channel =
            await connection.CreateChannelAsync(cancellationToken: cancellationToken);
        await TopologyInstaller.InstallAsync(channel, cancellationToken);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
