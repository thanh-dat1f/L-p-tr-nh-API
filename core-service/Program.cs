using core_service.Services;
using Polly;
using Polly.Extensions.Http;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls("http://localhost:3002");

// Add services to the container.
builder.Services.AddMemoryCache();
builder.Services.AddSingleton<KafkaProducerService>();
builder.Services.AddScoped<SpamDetectionService>();

// AI Classification with Circuit Breaker (Polly)
builder.Services.AddHttpClient<AiClassificationService>()
    .AddPolicyHandler(GetCircuitBreakerPolicy());

// Background consumer
builder.Services.AddHostedService<CoreEventConsumerService>();

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

var app = builder.Build();

app.UseSwagger();
app.UseSwaggerUI();

app.UseAuthorization();
app.MapControllers();

// Health check
app.MapGet("/health", () => Results.Ok(new { status = "healthy", service = "core-service", port = 3002 }));

app.Run();

/// <summary>
/// Circuit Breaker Policy: After 5 consecutive failures, open circuit for 30 seconds.
/// Then allow 1 trial call (half-open). If it succeeds, close circuit.
/// </summary>
static IAsyncPolicy<HttpResponseMessage> GetCircuitBreakerPolicy()
{
    return HttpPolicyExtensions
        .HandleTransientHttpError()
        .CircuitBreakerAsync(
            handledEventsAllowedBeforeBreaking: 5,
            durationOfBreak: TimeSpan.FromSeconds(30),
            onBreak: (result, breakDelay) =>
            {
                Console.WriteLine($"[Circuit Breaker] OPEN - AI API calls paused for {breakDelay.TotalSeconds}s. Reason: {result.Exception?.Message ?? result.Result?.StatusCode.ToString()}");
            },
            onReset: () =>
            {
                Console.WriteLine("[Circuit Breaker] CLOSED - AI API calls resumed.");
            },
            onHalfOpen: () =>
            {
                Console.WriteLine("[Circuit Breaker] HALF-OPEN - Testing AI API with one request...");
            });
}
