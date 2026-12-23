using Microsoft.EntityFrameworkCore;
using Order.Contracts.Data;
using Order.Worker;

var builder = Host.CreateApplicationBuilder(args);

var connectionString = OrderDatabasePath.ResolveConnectionString(
    builder.Configuration.GetConnectionString("OrderDb"));

builder.Services.AddDbContext<OrderDbContext>(options =>
    options.UseSqlite(connectionString));

builder.Services.AddHostedService<OrderProcessingWorker>();

var host = builder.Build();

// Dam bao Database da duoc khoi tao truoc khi Worker bat dau nhan job
using (var scope = host.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
    await db.Database.EnsureCreatedAsync();

    var logger = scope.ServiceProvider.GetRequiredService<ILogger<Program>>();
    logger.LogInformation("Order.Worker su dung Database: {ConnectionString}", connectionString);
}

await host.RunAsync();
