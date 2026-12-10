namespace Courier.Infrastructure.RabbitMQ;

public static class RabbitTopology
{
    // Exchanges
    public const string MainExchange = "courier.main";
    public const string RetryExchange = "courier.retry";
    public const string DeadLetterExchange = "courier.dlx";

    // Main Queues
    public const string ReportsGenerateQueue = "reports.generate";
    public const string EmailsSendQueue = "emails.send";

    // DLQ Queues
    public const string ReportsGenerateDlq = "reports.generate.dlq";
    public const string EmailsSendDlq = "emails.send.dlq";

    // Retry Queues - Report
    public const string ReportsGenerateRetry5s = "reports.generate.retry.5s";
    public const string ReportsGenerateRetry30s = "reports.generate.retry.30s";
    public const string ReportsGenerateRetry5m = "reports.generate.retry.5m";

    // Retry Queues - Email
    public const string EmailsSendRetry5s = "emails.send.retry.5s";
    public const string EmailsSendRetry30s = "emails.send.retry.30s";
    public const string EmailsSendRetry5m = "emails.send.retry.5m";

    // Retry Routing Keys
    public const string ReportsGenerateRetry5sRoutingKey = "reports.generate.5s";
    public const string ReportsGenerateRetry30sRoutingKey = "reports.generate.30s";
    public const string ReportsGenerateRetry5mRoutingKey = "reports.generate.5m";
    public const string EmailsSendRetry5sRoutingKey = "emails.send.5s";
    public const string EmailsSendRetry30sRoutingKey = "emails.send.30s";
    public const string EmailsSendRetry5mRoutingKey = "emails.send.5m";

    // TTL values
    public const int Retry5SecondsMs = 5000;
    public const int Retry30SecondsMs = 30000;
    public const int Retry5MinutesMs = 300000;
}