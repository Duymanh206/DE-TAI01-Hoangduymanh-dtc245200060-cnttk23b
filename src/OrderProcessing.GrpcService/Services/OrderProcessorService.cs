using DistributedOrderSystem.Grpc;
using Grpc.Core;

namespace OrderProcessing.GrpcService.Services;

public class OrderProcessorService : OrderProcessor.OrderProcessorBase
{
    private const int MaxTotalQuantity = 1000;
    private static readonly string ProcessorName = $"OrderProcessing.GrpcService ({Environment.MachineName})";
    private readonly ILogger<OrderProcessorService> _logger;

    public OrderProcessorService(ILogger<OrderProcessorService> logger)
    {
        _logger = logger;
    }

    public override Task<ProcessOrderGrpcReply> ValidateAndProcessOrder(
        ProcessOrderGrpcRequest request,
        ServerCallContext context)
    {
        ValidateRequest(request);

        var (finalStatus, reason) = EvaluateOrderOutcome(request);

        _logger.LogInformation(
            "Unary ValidateAndProcessOrder hoan tat cho don hang {OrderId}: {FinalStatus}",
            request.OrderId,
            finalStatus);

        return Task.FromResult(new ProcessOrderGrpcReply
        {
            OrderId = request.OrderId,
            FinalStatus = finalStatus,
            Reason = reason,
            ProcessedBy = ProcessorName
        });
    }

    public override async Task StreamOrderProgress(
        ProcessOrderGrpcRequest request,
        IServerStreamWriter<OrderProgressGrpcUpdate> responseStream,
        ServerCallContext context)
    {
        ValidateRequest(request);

        var ct = context.CancellationToken;
        _logger.LogInformation(
            "Bat dau StreamOrderProgress cho don hang {OrderId} cua khach hang {CustomerName}",
            request.OrderId,
            request.CustomerName);

        // Buoc 1: Phat trang thai khoi tao Pending
        await responseStream.WriteAsync(new OrderProgressGrpcUpdate
        {
            OrderId = request.OrderId,
            Status = "Pending",
            Reason = string.Empty,
            ProcessedBy = ProcessorName,
            UpdatedAtUtc = DateTimeOffset.UtcNow.ToString("O")
        }, ct);

        // Buoc 2: Sau 1.5 giay chuyen sang Processing
        await Task.Delay(TimeSpan.FromMilliseconds(1500), ct);
        await responseStream.WriteAsync(new OrderProgressGrpcUpdate
        {
            OrderId = request.OrderId,
            Status = "Processing",
            Reason = string.Empty,
            ProcessedBy = ProcessorName,
            UpdatedAtUtc = DateTimeOffset.UtcNow.ToString("O")
        }, ct);

        // Buoc 3: Sau 2 giay tiep theo chuyen sang Completed hoac Failed
        await Task.Delay(TimeSpan.FromMilliseconds(2000), ct);
        var (finalStatus, reason) = EvaluateOrderOutcome(request);

        await responseStream.WriteAsync(new OrderProgressGrpcUpdate
        {
            OrderId = request.OrderId,
            Status = finalStatus,
            Reason = reason,
            ProcessedBy = ProcessorName,
            UpdatedAtUtc = DateTimeOffset.UtcNow.ToString("O")
        }, ct);

        _logger.LogInformation(
            "Hoan tat StreamOrderProgress cho don hang {OrderId}: {FinalStatus}",
            request.OrderId,
            finalStatus);
    }

    private static void ValidateRequest(ProcessOrderGrpcRequest request)
    {
        if (string.IsNullOrWhiteSpace(request.OrderId) || !Guid.TryParse(request.OrderId, out _))
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "Ma don hang (order_id) khong hop le."));
        }

        if (string.IsNullOrWhiteSpace(request.CustomerName))
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "Ten khach hang (customer_name) khong duoc de trong."));
        }

        if (request.Items.Count == 0)
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "Don hang phai co it nhat mot san pham."));
        }

        long totalQuantity = 0;
        foreach (var item in request.Items)
        {
            if (string.IsNullOrWhiteSpace(item.ProductId) ||
                string.IsNullOrWhiteSpace(item.ProductName) ||
                item.Quantity <= 0 ||
                item.UnitPrice <= 0)
            {
                throw new RpcException(new Status(
                    StatusCode.InvalidArgument,
                    "Du lieu san pham (product_id, product_name, quantity, unit_price) khong hop le."));
            }

            totalQuantity += item.Quantity;
        }

        if (totalQuantity > MaxTotalQuantity)
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                $"Tong so luong san pham ({totalQuantity}) vuot qua gioi han cho phep ({MaxTotalQuantity})."));
        }
    }

    private static (string FinalStatus, string Reason) EvaluateOrderOutcome(ProcessOrderGrpcRequest request)
    {
        bool isOutOfStock = request.Items.Any(item =>
            string.Equals(item.ProductId, "OUT_OF_STOCK", StringComparison.OrdinalIgnoreCase));

        return isOutOfStock
            ? ("Failed", "San pham OUT_OF_STOCK da het hang trong kho.")
            : ("Completed", string.Empty);
    }
}
