using Microsoft.AspNetCore.Server.Kestrel.Core;
using OrderProcessing.GrpcService.Services;

var builder = WebApplication.CreateBuilder(args);

// Cau hinh Kestrel ho tro HTTP/2 (h2c) cho gRPC tren cong mac dinh http://localhost:5101
builder.WebHost.ConfigureKestrel(options =>
{
    options.ConfigureEndpointDefaults(listenOptions =>
    {
        listenOptions.Protocols = HttpProtocols.Http2;
    });
});

if (string.IsNullOrWhiteSpace(builder.Configuration["urls"]) &&
    string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("ASPNETCORE_URLS")))
{
    builder.WebHost.UseUrls("http://localhost:5101");
}

builder.Services.AddGrpc();

var app = builder.Build();

app.MapGrpcService<OrderProcessorService>();
app.MapGet("/", () => "OrderProcessing.GrpcService dang chay voi giao thuc gRPC (HTTP/2).");

app.Run();
