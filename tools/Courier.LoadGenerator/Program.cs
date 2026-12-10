using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Bogus;

const int totalRequests = 1000;
const int maxParallelRequests = 10;

var baseAddress = args.FirstOrDefault(arg =>
    Uri.TryCreate(arg, UriKind.Absolute, out _)) ?? "http://localhost:5035/";
using var client = new HttpClient { BaseAddress = new Uri(baseAddress) };

if (args.Contains("--edge-cases", StringComparer.OrdinalIgnoreCase))
{
    var edgeCases = new (string Name, string Json, string ContentType)[]
    {
        ("empty type", """{"type":""}""", "application/json"),
        ("whitespace type", JsonSerializer.Serialize(new { type = "   " }), "application/json"),
        ("type exactly 100 characters", JsonSerializer.Serialize(new { type = new string('x', 100) }), "application/json"),
        ("type over 100 characters", JsonSerializer.Serialize(new { type = new string('x', 101) }), "application/json"),
        ("unicode and punctuation", JsonSerializer.Serialize(new { type = "配送-report / café 'daily'" }), "application/json"),
        ("missing type", "{}", "application/json"),
        ("null type", """{"type":null}""", "application/json"),
        ("wrong JSON value type", """{"type":123}""", "application/json"),
        ("malformed JSON", """{"type":""", "application/json"),
        ("wrong content type", """{"type":"daily-sales"}""", "text/plain")
    };

    foreach (var edgeCase in edgeCases)
    {
        using var content = new StringContent(
            edgeCase.Json,
            Encoding.UTF8,
            edgeCase.ContentType);
        using var response = await client.PostAsync("api/reports", content);
        var responseBody = await response.Content.ReadAsStringAsync();

        if (responseBody.Length > 300)
        {
            responseBody = responseBody[..300] + "...";
        }

        Console.WriteLine(
            $"{edgeCase.Name}: {(int)response.StatusCode} {response.StatusCode} {responseBody}");
    }

    var duplicateBody = JsonSerializer.Serialize(new { type = "duplicate-submission" });
    for (var i = 1; i <= 2; i++)
    {
        using var content = new StringContent(duplicateBody, Encoding.UTF8, "application/json");
        using var response = await client.PostAsync("api/reports", content);
        Console.WriteLine($"duplicate submission {i}: {(int)response.StatusCode} {response.StatusCode}");
    }
}
else
{
    var faker = new Faker();
    var reportTypes = new[]
    {
        "daily-sales",
        "monthly-revenue",
        "delivery-performance",
        "customer-activity"
    };

    var requests = Enumerable.Range(1, totalRequests)
        .Select(index => new
        {
            Index = index,
            Body = new { type = faker.PickRandom(reportTypes) }
        })
        .ToArray();

    var failures = new ConcurrentBag<string>();
    var accepted = 0;

    await Parallel.ForEachAsync(
        requests,
        new ParallelOptions { MaxDegreeOfParallelism = maxParallelRequests },
        async (request, cancellationToken) =>
        {
            using var response = await client.PostAsJsonAsync(
                "api/reports",
                request.Body,
                cancellationToken);

            if (response.StatusCode == HttpStatusCode.Accepted)
            {
                Interlocked.Increment(ref accepted);
                return;
            }

            var body = await response.Content.ReadAsStringAsync(cancellationToken);
            failures.Add($"Request {request.Index}: {(int)response.StatusCode} {body}");
        });

    Console.WriteLine($"Accepted: {accepted}/{totalRequests}");
    Console.WriteLine($"Failed: {failures.Count}");

    foreach (var failure in failures.Take(10))
    {
        Console.WriteLine(failure);
    }
}
