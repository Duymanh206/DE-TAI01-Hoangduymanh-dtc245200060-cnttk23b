using System.Collections.Concurrent;
using System.Text;
using DistributedOrderSystem.Grpc;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.SignalR;

var builder = WebApplication.CreateBuilder(args);

// Dang ky OrderStore va SimpleOrderGraphqlExecutor Singleton trong Dependency Injection
builder.Services.AddSingleton<OrderStore>();
builder.Services.AddSingleton<SimpleOrderGraphqlExecutor>();

// Dang ky GrpcChannel va OrderProcessorClient vao DI (doc dia chi tu cau hinh GrpcServiceUrl, mac dinh http://localhost:5101)
var grpcServiceUrl = builder.Configuration["GrpcServiceUrl"] ?? "http://localhost:5101";
builder.Services.AddSingleton(_ => GrpcChannel.ForAddress(grpcServiceUrl));
builder.Services.AddSingleton(sp => new OrderProcessor.OrderProcessorClient(sp.GetRequiredService<GrpcChannel>()));

// Dang ky SignalR service
builder.Services.AddSignalR();

var app = builder.Build();

// Endpoint kiem tra trang thai service
app.MapGet("/", () => Results.Ok(new { service = "Order.Api", status = "running" }));

// GET /orders: ho tro query string tuy chon (status, customerName) de loc danh sach don hang
app.MapGet("/orders", (OrderStore store, string? status, string? customerName) =>
{
    var orders = store.GetOrders(status, customerName);
    return Results.Ok(orders);
});

// GET /orders/{id:guid}: tim don hang theo id voi rang buoc kieu Guid tren route
app.MapGet("/orders/{id:guid}", (OrderStore store, Guid id) =>
{
    if (!store.TryGetOrder(id, out var order) || order is null)
    {
        return Results.NotFound(new ApiError("ORDER_NOT_FOUND", "Khong tim thay don hang."));
    }

    return Results.Ok(order);
});

// POST /orders: tiep nhan don hang moi, goi OrderProcessing.GrpcService qua gRPC va day su kien SignalR
app.MapPost("/orders", (
    OrderStore store,
    IHubContext<OrderHub> hubContext,
    OrderProcessor.OrderProcessorClient grpcClient,
    IHostApplicationLifetime appLifetime,
    ILogger<Program> logger,
    CreateOrderRequest? request) =>
{
    if (request is null || string.IsNullOrWhiteSpace(request.CustomerName))
    {
        return Results.BadRequest(new ApiError("INVALID_CUSTOMER", "Ten khach hang khong duoc de trong."));
    }

    if (request.Items is null || request.Items.Count == 0)
    {
        return Results.BadRequest(new ApiError("EMPTY_ORDER_ITEMS", "Don hang phai co it nhat mot san pham."));
    }

    if (request.Items.Any(item => item is null ||
                                 string.IsNullOrWhiteSpace(item.ProductId) ||
                                 string.IsNullOrWhiteSpace(item.ProductName) ||
                                 item.Quantity <= 0 ||
                                 item.UnitPrice <= 0))
    {
        return Results.BadRequest(new ApiError("INVALID_ORDER_ITEM", "Thong tin san pham va so luong khong hop le."));
    }

    var orderItems = request.Items
        .Select(i => new OrderItemDto(i.ProductId, i.ProductName, i.Quantity, i.UnitPrice))
        .ToList();

    var totalAmount = orderItems.Sum(i => i.Quantity * i.UnitPrice);
    var now = DateTimeOffset.UtcNow;

    var order = new OrderDto(
        Id: Guid.NewGuid(),
        CustomerName: request.CustomerName.Trim(),
        Items: orderItems,
        TotalAmount: totalAmount,
        Status: "Pending",
        CreatedAt: now,
        UpdatedAt: now
    );

    store.AddOrder(order);

    // Khoi chay tac vu nen giao tiep noi bo voi OrderProcessing.GrpcService qua gRPC
    _ = Task.Run(() => ProcessOrderViaGrpcAsync(
        order,
        store,
        hubContext,
        grpcClient,
        logger,
        appLifetime.ApplicationStopping));

    return Results.Created($"/orders/{order.Id}", order);
});

// POST /graphql: diem cuoi GraphQL linh hoat cho phep Client chon truong va loc don hang
app.MapPost("/graphql", (SimpleOrderGraphqlExecutor executor, GraphqlRequest? request) =>
{
    var (isValid, response) = executor.Execute(request?.Query);
    return isValid
        ? Results.Ok(response)
        : Results.BadRequest(response);
});

// Anh xa SignalR Hub
app.MapHub<OrderHub>("/hubs/orders");

app.Run();

// Goi OrderProcessing.GrpcService (Server Streaming voi deadline 10 giay & CancellationToken) va day tien do qua SignalR
static async Task ProcessOrderViaGrpcAsync(
    OrderDto order,
    OrderStore store,
    IHubContext<OrderHub> hubContext,
    OrderProcessor.OrderProcessorClient grpcClient,
    ILogger logger,
    CancellationToken cancellationToken)
{
    var grpcRequest = new ProcessOrderGrpcRequest
    {
        OrderId = order.Id.ToString(),
        CustomerName = order.CustomerName
    };

    foreach (var item in order.Items)
    {
        grpcRequest.Items.Add(new OrderItemGrpcMessage
        {
            ProductId = item.ProductId,
            ProductName = item.ProductName,
            Quantity = item.Quantity,
            UnitPrice = (double)item.UnitPrice
        });
    }

    try
    {
        using var call = grpcClient.StreamOrderProgress(
            grpcRequest,
            deadline: DateTime.UtcNow.AddSeconds(10),
            cancellationToken: cancellationToken);

        await foreach (var update in call.ResponseStream.ReadAllAsync(cancellationToken))
        {
            var updatedAt = DateTimeOffset.TryParse(update.UpdatedAtUtc, out var parsedTime)
                ? parsedTime
                : DateTimeOffset.UtcNow;

            // Bo qua su kien trung trang thai khoi tao Pending de chi day cac buoc chuyen trang thai thuc te
            if (store.TryGetOrder(order.Id, out var currentOrder) &&
                currentOrder is not null &&
                string.Equals(currentOrder.Status, update.Status, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (store.TryUpdateStatus(order.Id, update.Status, updatedAt, out var updatedOrder, out var oldStatus) &&
                updatedOrder is not null)
            {
                var reason = string.IsNullOrWhiteSpace(update.Reason) ? null : update.Reason;
                var message = new OrderStatusChangedMessage(
                    OrderId: order.Id,
                    CustomerName: updatedOrder.CustomerName,
                    OldStatus: oldStatus,
                    NewStatus: update.Status,
                    UpdatedAt: updatedAt,
                    Reason: reason
                );

                logger.LogInformation(
                    "gRPC StreamOrderProgress tu {ProcessedBy} | Don {OrderId}: {OldStatus} -> {NewStatus}",
                    update.ProcessedBy,
                    order.Id,
                    oldStatus,
                    update.Status);

                await hubContext.Clients
                    .Group($"order:{order.Id}")
                    .SendAsync("OrderStatusChanged", message, cancellationToken);
            }
        }
    }
    catch (RpcException rpcEx)
    {
        logger.LogWarning(
            "Loi gRPC khi xu ly don hang {OrderId}: {StatusCode} - {Detail}",
            order.Id,
            rpcEx.StatusCode,
            rpcEx.Status.Detail);

        var failedAt = DateTimeOffset.UtcNow;
        var failureReason = $"Loi gRPC ({rpcEx.StatusCode}): {rpcEx.Status.Detail}";

        if (store.TryUpdateStatus(order.Id, "Failed", failedAt, out var failedOrder, out var oldStatus) &&
            failedOrder is not null)
        {
            var failMessage = new OrderStatusChangedMessage(
                OrderId: order.Id,
                CustomerName: failedOrder.CustomerName,
                OldStatus: oldStatus,
                NewStatus: "Failed",
                UpdatedAt: failedAt,
                Reason: failureReason
            );

            await hubContext.Clients
                .Group($"order:{order.Id}")
                .SendAsync("OrderStatusChanged", failMessage, CancellationToken.None);
        }
    }
    catch (Exception ex)
    {
        logger.LogError(ex, "Loi khong mong muon khi goi gRPC xu ly don hang {OrderId}", order.Id);
    }
}

// Hub SignalR quan ly dang ky/huy dang ky theo doi don hang
public class OrderHub : Hub
{
    public async Task WatchOrder(string orderId)
    {
        if (string.IsNullOrWhiteSpace(orderId))
        {
            return;
        }

        await Groups.AddToGroupAsync(Context.ConnectionId, $"order:{orderId.Trim()}");
    }

    public async Task UnwatchOrder(string orderId)
    {
        if (string.IsNullOrWhiteSpace(orderId))
        {
            return;
        }

        await Groups.RemoveFromGroupAsync(Context.ConnectionId, $"order:{orderId.Trim()}");
    }
}

// Lop quan ly luu tru don hang trong bo nho an toan luong (Thread-safe)
public class OrderStore
{
    private readonly ConcurrentDictionary<Guid, OrderDto> _orders = new();

    public OrderStore()
    {
        var createdAt1 = DateTimeOffset.UtcNow.AddMinutes(-10);
        var order1 = new OrderDto(
            Id: Guid.Parse("11111111-1111-1111-1111-111111111111"),
            CustomerName: "Nguyen Van A",
            Items: new List<OrderItemDto>
            {
                new("P001", "Ban phim co", 1, 1200000m),
                new("P002", "Chuot khong day", 2, 450000m)
            },
            TotalAmount: 2100000m,
            Status: "Pending",
            CreatedAt: createdAt1,
            UpdatedAt: createdAt1
        );

        var createdAt2 = DateTimeOffset.UtcNow.AddMinutes(-5);
        var order2 = new OrderDto(
            Id: Guid.Parse("22222222-2222-2222-2222-222222222222"),
            CustomerName: "Tran Thi B",
            Items: new List<OrderItemDto>
            {
                new("P003", "Tai nghe Gaming", 1, 890000m)
            },
            TotalAmount: 890000m,
            Status: "Pending",
            CreatedAt: createdAt2,
            UpdatedAt: createdAt2
        );

        _orders.TryAdd(order1.Id, order1);
        _orders.TryAdd(order2.Id, order2);
    }

    public IEnumerable<OrderDto> GetOrders(string? status = null, string? customerName = null)
    {
        var query = _orders.Values.AsEnumerable();

        if (!string.IsNullOrWhiteSpace(status))
        {
            query = query.Where(o => o.Status.Equals(status.Trim(), StringComparison.OrdinalIgnoreCase));
        }

        if (!string.IsNullOrWhiteSpace(customerName))
        {
            query = query.Where(o => o.CustomerName.Contains(customerName.Trim(), StringComparison.OrdinalIgnoreCase));
        }

        return query.OrderByDescending(o => o.CreatedAt);
    }

    public bool TryGetOrder(Guid id, out OrderDto? order)
    {
        return _orders.TryGetValue(id, out order);
    }

    public void AddOrder(OrderDto order)
    {
        _orders.TryAdd(order.Id, order);
    }

    public bool TryUpdateStatus(Guid id, string newStatus, DateTimeOffset updatedAt, out OrderDto? updatedOrder, out string oldStatus)
    {
        while (_orders.TryGetValue(id, out var current))
        {
            oldStatus = current.Status;
            var updated = current with { Status = newStatus, UpdatedAt = updatedAt };
            if (_orders.TryUpdate(id, updated, current))
            {
                updatedOrder = updated;
                return true;
            }
        }
        updatedOrder = null;
        oldStatus = string.Empty;
        return false;
    }
}

// Bo thuc thi GraphQL rut gon cho vung truy van orders theo mau Chuong 4 giao trinh
public class SimpleOrderGraphqlExecutor
{
    private static readonly string[] SupportedOrderFieldList =
    [
        "id",
        "customerName",
        "status",
        "totalAmount",
        "itemCount",
        "createdAt",
        "updatedAt",
        "items"
    ];

    private static readonly HashSet<string> SupportedOrderFields = new(SupportedOrderFieldList, StringComparer.Ordinal);

    private static readonly string[] SupportedItemFieldList =
    [
        "productId",
        "productName",
        "quantity",
        "unitPrice"
    ];

    private static readonly HashSet<string> SupportedItemFields = new(SupportedItemFieldList, StringComparer.Ordinal);

    private static readonly HashSet<string> SupportedArguments = new(["status", "customerName", "id"], StringComparer.Ordinal);

    private readonly OrderStore _store;

    public SimpleOrderGraphqlExecutor(OrderStore store)
    {
        _store = store;
    }

    public (bool IsValid, GraphqlResponse Response) Execute(string? rawQuery)
    {
        if (string.IsNullOrWhiteSpace(rawQuery))
        {
            return Fail("Truy van GraphQL khong duoc de trong.");
        }

        var cleaned = StripComments(rawQuery).Trim();
        if (cleaned.Length == 0)
        {
            return Fail("Truy van GraphQL khong duoc de trong.");
        }

        int pos = 0;

        // Ho tro ca cu phap day du 'query [TenTruyVan] { ... }' va rut gon '{ ... }'
        if (cleaned[pos] != '{')
        {
            var operation = ReadIdentifier(cleaned, ref pos);
            if (operation is null)
            {
                return Fail("Sai cu phap GraphQL: Truy van phai bat dau bang tu khoa 'query' hoac khoi '{ ... }'.");
            }

            if (!operation.Equals("query", StringComparison.Ordinal))
            {
                return Fail($"Thao tac '{operation}' khong duoc ho tro. Endpoint /graphql chi ho tro truy van 'query'.");
            }

            SkipWhitespace(cleaned, ref pos);

            // Bo qua ten operation tuy chon (vi du: query GetOrders { ... })
            if (pos < cleaned.Length && (char.IsLetter(cleaned[pos]) || cleaned[pos] == '_'))
            {
                _ = ReadIdentifier(cleaned, ref pos);
                SkipWhitespace(cleaned, ref pos);
            }
        }

        if (pos >= cleaned.Length || cleaned[pos] != '{')
        {
            return Fail("Sai cu phap GraphQL: Thieu khoi truy van '{ ... }'.");
        }

        if (!TryExtractBalancedBlock(cleaned, ref pos, '{', '}', out var rootBlock, out var rootBlockError))
        {
            return Fail(rootBlockError!);
        }

        SkipWhitespace(cleaned, ref pos);
        if (pos < cleaned.Length)
        {
            return Fail($"Sai cu phap GraphQL: Noi dung du thua sau khoi truy van: '{cleaned[pos..]}'.");
        }

        // Phan tich vung truy van goc ben trong { ... }
        int rPos = 0;
        SkipWhitespace(rootBlock, ref rPos);
        if (rPos >= rootBlock.Length)
        {
            return Fail("Sai cu phap GraphQL: Khoi truy van rong.");
        }

        var rootField = ReadIdentifier(rootBlock, ref rPos);
        if (rootField is null)
        {
            return Fail("Sai cu phap GraphQL: Ten vung truy van khong hop le.");
        }

        if (!rootField.Equals("orders", StringComparison.Ordinal))
        {
            return Fail($"Vung truy van '{rootField}' khong duoc ho tro. Chi ho tro vung 'orders'.");
        }

        var errors = new List<string>();
        var filterArgs = new Dictionary<string, string>(StringComparer.Ordinal);
        Guid? idFilter = null;

        SkipWhitespace(rootBlock, ref rPos);

        // Phan tich doi so loc tuy chon orders(status: "...", customerName: "...", id: "...")
        if (rPos < rootBlock.Length && rootBlock[rPos] == '(')
        {
            if (!TryExtractBalancedBlock(rootBlock, ref rPos, '(', ')', out var argsBlock, out var argsError))
            {
                return Fail(argsError!);
            }

            if (string.IsNullOrWhiteSpace(argsBlock))
            {
                return Fail("Sai cu phap GraphQL: Danh sach doi so trong 'orders()' khong duoc de trong.");
            }

            int aPos = 0;
            while (true)
            {
                SkipWhitespaceAndCommas(argsBlock, ref aPos);
                if (aPos >= argsBlock.Length)
                {
                    break;
                }

                var argName = ReadIdentifier(argsBlock, ref aPos);
                if (argName is null)
                {
                    return Fail($"Sai cu phap GraphQL trong danh sach doi so cua 'orders' tai '{argsBlock[aPos..]}'.");
                }

                SkipWhitespace(argsBlock, ref aPos);
                if (aPos >= argsBlock.Length || argsBlock[aPos] != ':')
                {
                    return Fail($"Sai cu phap GraphQL: Thieu dau ':' sau doi so '{argName}'.");
                }
                aPos++;

                SkipWhitespace(argsBlock, ref aPos);
                if (!TryReadQuotedString(argsBlock, ref aPos, out var argValue, out var quoteError))
                {
                    return Fail(quoteError!);
                }

                if (!SupportedArguments.Contains(argName))
                {
                    errors.Add($"Doi so '{argName}' khong duoc ho tro tren vung 'orders'. Cac doi so ho tro: status, customerName, id.");
                }
                else if (argName == "id")
                {
                    if (Guid.TryParse(argValue, out var parsedId))
                    {
                        idFilter = parsedId;
                    }
                    else
                    {
                        errors.Add($"Gia tri doi so 'id' ('{argValue}') khong phai dinh dang Guid hop le.");
                    }
                }
                else
                {
                    filterArgs[argName] = argValue;
                }
            }

            SkipWhitespace(rootBlock, ref rPos);
        }

        if (rPos >= rootBlock.Length || rootBlock[rPos] != '{')
        {
            return Fail("Sai cu phap GraphQL: Thieu danh sach truong can chon '{ ... }' cho vung 'orders'.");
        }

        if (!TryExtractBalancedBlock(rootBlock, ref rPos, '{', '}', out var fieldsBlock, out var fieldsError))
        {
            return Fail(fieldsError!);
        }

        SkipWhitespace(rootBlock, ref rPos);
        if (rPos < rootBlock.Length)
        {
            return Fail($"Sai cu phap GraphQL: Noi dung khong hop le ngoai vung 'orders': '{rootBlock[rPos..]}'.");
        }

        // Phan tich danh sach cac truong (field selection) ma Client yeu cau
        var selectedFields = new List<string>();
        List<string>? selectedItemSubFields = null;

        int fPos = 0;
        while (true)
        {
            SkipWhitespaceAndCommas(fieldsBlock, ref fPos);
            if (fPos >= fieldsBlock.Length)
            {
                break;
            }

            var fieldName = ReadIdentifier(fieldsBlock, ref fPos);
            if (fieldName is null)
            {
                return Fail($"Sai cu phap GraphQL tai ky tu '{fieldsBlock[fPos]}' trong danh sach truong cua 'orders'.");
            }

            int lookahead = fPos;
            SkipWhitespace(fieldsBlock, ref lookahead);
            bool hasSubSelection = lookahead < fieldsBlock.Length && fieldsBlock[lookahead] == '{';

            string? subSelectionBlock = null;
            if (hasSubSelection)
            {
                fPos = lookahead;
                if (!TryExtractBalancedBlock(fieldsBlock, ref fPos, '{', '}', out subSelectionBlock, out var subError))
                {
                    return Fail(subError!);
                }
            }

            if (!SupportedOrderFields.Contains(fieldName))
            {
                errors.Add($"Truong '{fieldName}' khong duoc ho tro tren kieu Order. Cac truong ho tro: {string.Join(", ", SupportedOrderFieldList)}.");
                continue;
            }

            if (hasSubSelection)
            {
                if (fieldName != "items")
                {
                    errors.Add($"Truong '{fieldName}' la kieu gia tri don, khong ho tro chon truong con.");
                    continue;
                }

                var subFields = ParseItemSubFields(subSelectionBlock!, errors);
                if (subFields is null)
                {
                    return (false, new GraphqlResponse(null, errors.ToArray()));
                }

                selectedItemSubFields = subFields;
            }

            if (!selectedFields.Contains(fieldName, StringComparer.Ordinal))
            {
                selectedFields.Add(fieldName);
            }
        }

        if (selectedFields.Count == 0 && errors.Count == 0)
        {
            return Fail("Truy van phai chon it nhat mot truong du lieu trong vung 'orders'.");
        }

        if (errors.Count > 0)
        {
            return (false, new GraphqlResponse(null, errors.ToArray()));
        }

        // Truy xuat va loc don hang tu OrderStore
        filterArgs.TryGetValue("status", out var statusFilter);
        filterArgs.TryGetValue("customerName", out var customerFilter);

        var orders = _store.GetOrders(statusFilter, customerFilter);
        if (idFilter.HasValue)
        {
            orders = orders.Where(o => o.Id == idFilter.Value);
        }

        // Chi anh xa dung cac truong ma Client da chon vao Data
        var itemFieldsToProject = selectedItemSubFields ?? SupportedItemFieldList.ToList();
        var projectedOrders = orders
            .Select(order => ProjectOrder(order, selectedFields, itemFieldsToProject))
            .ToList();

        var data = new Dictionary<string, object?>
        {
            ["orders"] = projectedOrders
        };

        return (true, new GraphqlResponse(data, null));
    }

    private static List<string>? ParseItemSubFields(string subBlock, List<string> errors)
    {
        var subFields = new List<string>();
        int pos = 0;

        while (true)
        {
            SkipWhitespaceAndCommas(subBlock, ref pos);
            if (pos >= subBlock.Length)
            {
                break;
            }

            var subField = ReadIdentifier(subBlock, ref pos);
            if (subField is null)
            {
                errors.Add($"Sai cu phap GraphQL tai ky tu '{subBlock[pos]}' trong danh sach truong con cua 'items'.");
                return null;
            }

            if (!SupportedItemFields.Contains(subField))
            {
                errors.Add($"Truong con '{subField}' khong duoc ho tro trong 'items'. Cac truong ho tro: {string.Join(", ", SupportedItemFieldList)}.");
                continue;
            }

            if (!subFields.Contains(subField, StringComparer.Ordinal))
            {
                subFields.Add(subField);
            }
        }

        if (subFields.Count == 0 && errors.Count == 0)
        {
            errors.Add("Phai chon it nhat mot truong con khi truy van 'items { ... }'.");
        }

        return subFields;
    }

    private static Dictionary<string, object?> ProjectOrder(
        OrderDto order,
        List<string> selectedFields,
        List<string> itemSubFields)
    {
        var result = new Dictionary<string, object?>(selectedFields.Count);

        foreach (var field in selectedFields)
        {
            result[field] = field switch
            {
                "id" => order.Id,
                "customerName" => order.CustomerName,
                "status" => order.Status,
                "totalAmount" => order.TotalAmount,
                "itemCount" => order.Items.Count,
                "createdAt" => order.CreatedAt,
                "updatedAt" => order.UpdatedAt,
                "items" => order.Items.Select(item => ProjectOrderItem(item, itemSubFields)).ToList(),
                _ => null
            };
        }

        return result;
    }

    private static Dictionary<string, object?> ProjectOrderItem(OrderItemDto item, List<string> itemSubFields)
    {
        var result = new Dictionary<string, object?>(itemSubFields.Count);

        foreach (var subField in itemSubFields)
        {
            result[subField] = subField switch
            {
                "productId" => item.ProductId,
                "productName" => item.ProductName,
                "quantity" => item.Quantity,
                "unitPrice" => item.UnitPrice,
                _ => null
            };
        }

        return result;
    }

    private static (bool IsValid, GraphqlResponse Response) Fail(string message)
        => (false, new GraphqlResponse(null, [message]));

    private static string StripComments(string input)
    {
        var sb = new StringBuilder(input.Length);
        bool inQuotes = false;

        for (int i = 0; i < input.Length; i++)
        {
            char c = input[i];
            if (inQuotes)
            {
                if (c == '\\' && i + 1 < input.Length)
                {
                    sb.Append(c);
                    sb.Append(input[++i]);
                    continue;
                }

                if (c == '"')
                {
                    inQuotes = false;
                }

                sb.Append(c);
                continue;
            }

            if (c == '"')
            {
                inQuotes = true;
                sb.Append(c);
                continue;
            }

            if (c == '#')
            {
                while (i < input.Length && input[i] != '\n')
                {
                    i++;
                }

                if (i < input.Length)
                {
                    sb.Append('\n');
                }
                continue;
            }

            sb.Append(c);
        }

        return sb.ToString();
    }

    private static void SkipWhitespace(string text, ref int pos)
    {
        while (pos < text.Length && char.IsWhiteSpace(text[pos]))
        {
            pos++;
        }
    }

    private static void SkipWhitespaceAndCommas(string text, ref int pos)
    {
        while (pos < text.Length && (char.IsWhiteSpace(text[pos]) || text[pos] == ','))
        {
            pos++;
        }
    }

    private static string? ReadIdentifier(string text, ref int pos)
    {
        if (pos >= text.Length || (!char.IsLetter(text[pos]) && text[pos] != '_'))
        {
            return null;
        }

        int start = pos;
        pos++;
        while (pos < text.Length && (char.IsLetterOrDigit(text[pos]) || text[pos] == '_'))
        {
            pos++;
        }

        return text[start..pos];
    }

    private static bool TryReadQuotedString(string text, ref int pos, out string value, out string? error)
    {
        value = string.Empty;
        error = null;

        if (pos >= text.Length || text[pos] != '"')
        {
            error = "Sai cu phap GraphQL: Gia tri doi so chuoi phai nam trong dau nhay kep '\"...\"'.";
            return false;
        }

        pos++;
        var sb = new StringBuilder();
        while (pos < text.Length)
        {
            char c = text[pos++];
            if (c == '\\' && pos < text.Length)
            {
                sb.Append(text[pos++]);
                continue;
            }

            if (c == '"')
            {
                value = sb.ToString();
                return true;
            }

            sb.Append(c);
        }

        error = "Sai cu phap GraphQL: Chuoi gia tri doi so chua duoc dong dau nhay kep '\"'.";
        return false;
    }

    private static bool TryExtractBalancedBlock(
        string text,
        ref int pos,
        char openChar,
        char closeChar,
        out string content,
        out string? error)
    {
        content = string.Empty;
        error = null;

        if (pos >= text.Length || text[pos] != openChar)
        {
            error = $"Sai cu phap GraphQL: Thieu ky tu mo '{openChar}'.";
            return false;
        }

        pos++;
        int start = pos;
        int depth = 1;
        bool inQuotes = false;

        while (pos < text.Length)
        {
            char c = text[pos];
            if (inQuotes)
            {
                if (c == '\\' && pos + 1 < text.Length)
                {
                    pos += 2;
                    continue;
                }

                if (c == '"')
                {
                    inQuotes = false;
                }

                pos++;
                continue;
            }

            if (c == '"')
            {
                inQuotes = true;
            }
            else if (c == openChar)
            {
                depth++;
            }
            else if (c == closeChar)
            {
                depth--;
                if (depth == 0)
                {
                    content = text[start..pos];
                    pos++;
                    return true;
                }
            }

            pos++;
        }

        error = inQuotes
            ? "Sai cu phap GraphQL: Chuoi ky tu chua duoc dong dau nhay kep '\"'."
            : $"Sai cu phap GraphQL: Dau ngoac '{openChar}' va '{closeChar}' khong can bang.";
        return false;
    }
}

// Khai bao cac record DTO va Message theo yeu cau De tai 01
public record OrderItemDto(string ProductId, string ProductName, int Quantity, decimal UnitPrice);
public record CreateOrderItemRequest(string ProductId, string ProductName, int Quantity, decimal UnitPrice);
public record CreateOrderRequest(string CustomerName, List<CreateOrderItemRequest> Items);
public record OrderDto(Guid Id, string CustomerName, List<OrderItemDto> Items, decimal TotalAmount, string Status, DateTimeOffset CreatedAt, DateTimeOffset UpdatedAt);
public record OrderStatusChangedMessage(Guid OrderId, string CustomerName, string OldStatus, string NewStatus, DateTimeOffset UpdatedAt, string? Reason);
public record GraphqlRequest(string Query);
public record GraphqlResponse(object? Data, string[]? Errors);
public record ApiError(string Code, string Message);
