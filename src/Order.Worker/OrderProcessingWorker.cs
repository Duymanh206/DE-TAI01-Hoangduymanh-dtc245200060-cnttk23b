using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Order.Contracts;
using Order.Contracts.Data;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Order.Worker;

public class OrderProcessingWorker : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IConfiguration _configuration;
    private readonly ILogger<OrderProcessingWorker> _logger;

    private IConnection? _connection;
    private IChannel? _channel;

    public OrderProcessingWorker(
        IServiceScopeFactory scopeFactory,
        IConfiguration configuration,
        ILogger<OrderProcessingWorker> logger)
    {
        _scopeFactory = scopeFactory;
        _configuration = configuration;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var hostName = _configuration["RabbitMq:HostName"] ?? "localhost";
        var port = _configuration.GetValue("RabbitMq:Port", 5672);
        var userName = _configuration["RabbitMq:UserName"] ?? "guest";
        var password = _configuration["RabbitMq:Password"] ?? "guest";

        var factory = new ConnectionFactory
        {
            HostName = hostName,
            Port = port,
            UserName = userName,
            Password = password
        };

        _logger.LogInformation(
            "Dang ket noi toi RabbitMQ ({HostName}:{Port}) de lang nghe queue '{QueueName}'...",
            hostName,
            port,
            MessagingNames.OrderProcessingQueue);

        _connection = await factory.CreateConnectionAsync(stoppingToken);
        _channel = await _connection.CreateChannelAsync(cancellationToken: stoppingToken);

        await _channel.QueueDeclareAsync(
            queue: MessagingNames.OrderProcessingQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);

        await _channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            await HandleMessageAsync(ea, stoppingToken);
        };

        await _channel.BasicConsumeAsync(
            queue: MessagingNames.OrderProcessingQueue,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        _logger.LogInformation(
            "Order.Worker da san sang nhan thong diep tu queue '{QueueName}'.",
            MessagingNames.OrderProcessingQueue);

        try
        {
            await Task.Delay(Timeout.Infinite, stoppingToken);
        }
        catch (OperationCanceledException)
        {
            // Dung binh thuong khi nhan tin hieu shutdown
        }
    }

    private async Task HandleMessageAsync(BasicDeliverEventArgs ea, CancellationToken stoppingToken)
    {
        if (_channel is null)
        {
            return;
        }

        OrderProcessingJobMessage? job;
        try
        {
            job = JsonSerializer.Deserialize<OrderProcessingJobMessage>(ea.Body.Span);
            if (job is null || job.OrderId == Guid.Empty)
            {
                _logger.LogError(
                    "Thong diep khong hop le (null hoac OrderId rong). Tu choi va khong requeue (DeliveryTag={DeliveryTag}).",
                    ea.DeliveryTag);

                await _channel.BasicNackAsync(
                    deliveryTag: ea.DeliveryTag,
                    multiple: false,
                    requeue: false,
                    cancellationToken: stoppingToken);
                return;
            }
        }
        catch (JsonException ex)
        {
            _logger.LogError(
                ex,
                "Khong the deserialize thong diep OrderProcessingJobMessage. Tu choi va khong requeue (DeliveryTag={DeliveryTag}).",
                ea.DeliveryTag);

            await _channel.BasicNackAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false,
                requeue: false,
                cancellationToken: stoppingToken);
            return;
        }

        _logger.LogInformation(
            "Nhan job xu ly don hang {OrderId} (Khach hang: {CustomerName}, So san pham: {ItemCount}).",
            job.OrderId,
            job.CustomerName,
            job.Items.Count);

        using var scope = _scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();

        var order = await db.Orders
            .Include(o => o.Items)
            .FirstOrDefaultAsync(o => o.Id == job.OrderId, stoppingToken);

        if (order is null)
        {
            _logger.LogWarning(
                "Khong tim thay don hang {OrderId} trong Database. Bo qua va tu choi thong diep.",
                job.OrderId);

            await _channel.BasicNackAsync(
                deliveryTag: ea.DeliveryTag,
                multiple: false,
                requeue: false,
                cancellationToken: stoppingToken);
            return;
        }

        // Buoc 1: Cap nhat trang thai Processing vao Database
        order.Status = "Processing";
        order.UpdatedAt = DateTimeOffset.UtcNow;
        await db.SaveChangesAsync(stoppingToken);

        _logger.LogInformation("Don hang {OrderId} -> Processing (da luu Database).", order.Id);

        // Buoc 2: Gia lap thoi gian xu ly nghiep vu (2 giay)
        await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);

        // Buoc 3: Kiem tra ton kho (OUT_OF_STOCK -> Failed, nguoc lai -> Completed)
        bool hasOutOfStock = job.Items.Any(i =>
                                 string.Equals(i.ProductId, "OUT_OF_STOCK", StringComparison.OrdinalIgnoreCase)) ||
                             order.Items.Any(i =>
                                 string.Equals(i.ProductId, "OUT_OF_STOCK", StringComparison.OrdinalIgnoreCase));

        order.Status = hasOutOfStock ? "Failed" : "Completed";
        order.UpdatedAt = DateTimeOffset.UtcNow;
        await db.SaveChangesAsync(stoppingToken);

        _logger.LogInformation(
            "Don hang {OrderId} -> {Status} (da luu Database).",
            order.Id,
            order.Status);

        // Buoc 4: Xac nhan hoan tat voi RabbitMQ
        await _channel.BasicAckAsync(
            deliveryTag: ea.DeliveryTag,
            multiple: false,
            cancellationToken: stoppingToken);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_channel is not null)
        {
            await _channel.CloseAsync(cancellationToken);
            await _channel.DisposeAsync();
        }

        if (_connection is not null)
        {
            await _connection.CloseAsync(cancellationToken);
            await _connection.DisposeAsync();
        }

        await base.StopAsync(cancellationToken);
    }
}
