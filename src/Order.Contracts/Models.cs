namespace Order.Contracts;

public record OrderItemDto(string ProductId, string ProductName, int Quantity, decimal UnitPrice);
public record CreateOrderItemRequest(string ProductId, string ProductName, int Quantity, decimal UnitPrice);
public record CreateOrderRequest(string CustomerName, List<CreateOrderItemRequest> Items);
public record OrderDto(
    Guid Id,
    string CustomerName,
    List<OrderItemDto> Items,
    decimal TotalAmount,
    string Status,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt);

public record OrderStatusChangedMessage(
    Guid OrderId,
    string CustomerName,
    string OldStatus,
    string NewStatus,
    DateTimeOffset UpdatedAt,
    string? Reason);

public record OrderProcessingJobMessage(
    Guid OrderId,
    string CustomerName,
    List<OrderItemDto> Items,
    DateTimeOffset CreatedAt);

public record GraphqlRequest(string Query);
public record GraphqlResponse(object? Data, string[]? Errors);
public record ApiError(string Code, string Message);
