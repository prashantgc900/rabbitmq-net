using RabbitMQ.Client;
using System.Text;
using System.Text.Json;

var factory = new ConnectionFactory
{
    HostName = "localhost",
    Port = 5672,
    UserName = "guest",
    Password = "guest",
    ClientProvidedName = "ReliabilityOrdersProducer"
};

using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));

// Define names for exchange, queue and routing key
string exchangeName = "reliability-exchange";
string deadExchangeName = "dead-letter-exchange";
string queueName = "order-queue";
string routingKey = "reliability-order-route";

// Declare and bind exchange, order queue and dead letter queue
var orderQueueArgs = new Dictionary<string, object?>
{
    {"x-dead-letter-exchange", deadExchangeName}
};

await channel.ExchangeDeclareAsync(exchangeName, ExchangeType.Direct, durable: true);
await channel.ExchangeDeclareAsync(deadExchangeName, ExchangeType.Fanout, durable: true);
await channel.QueueDeclareAsync(queueName, durable: true, autoDelete: false, arguments: orderQueueArgs, exclusive: false);
await channel.QueueBindAsync(queueName, exchangeName, routingKey);

for (int i = 0; i < 10; i++)
{
    var order = new Order(orderId: i, orderName: $"Order {i}", description: $"Description for order {i}");
    await PublishMessage(order);
    Console.WriteLine($"Order {i} sent.");
}

await PublishMessage(new Order(99, string.Empty, "Test Description"));
Console.WriteLine("Order with invalid orderName sent");

await PublishMessage(new Order(100, "Test Name", string.Empty));
Console.WriteLine("Order with invalid description sent");

async Task PublishMessage(Order order)
{
    var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(order));
    await channel.BasicPublishAsync(exchangeName, routingKey, body: body, mandatory: true, basicProperties: new BasicProperties
    {
        Persistent = true,
        ContentType = "application/json",
        Headers = new Dictionary<string, object?>
        {
            {"x-retry-count", 0}
        }
    });
}

public record Order(int orderId, string orderName, string description);


