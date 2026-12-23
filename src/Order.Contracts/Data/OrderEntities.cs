namespace Order.Contracts.Data;

public class OrderEntity
{
    public Guid Id { get; set; }
    public string CustomerName { get; set; } = string.Empty;
    public decimal TotalAmount { get; set; }
    public string Status { get; set; } = "Pending";
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
    public List<OrderItemEntity> Items { get; set; } = new();

    public OrderDto ToDto()
    {
        return new OrderDto(
            Id: Id,
            CustomerName: CustomerName,
            Items: Items
                .Select(i => new OrderItemDto(i.ProductId, i.ProductName, i.Quantity, i.UnitPrice))
                .ToList(),
            TotalAmount: TotalAmount,
            Status: Status,
            CreatedAt: CreatedAt,
            UpdatedAt: UpdatedAt);
    }
}

public class OrderItemEntity
{
    public int Id { get; set; }
    public Guid OrderId { get; set; }
    public string ProductId { get; set; } = string.Empty;
    public string ProductName { get; set; } = string.Empty;
    public int Quantity { get; set; }
    public decimal UnitPrice { get; set; }

    public OrderEntity? Order { get; set; }
}
