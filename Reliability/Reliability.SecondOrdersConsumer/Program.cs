using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

var factory = new ConnectionFactory
{
    HostName = "localhost",
    Port = 5672,
    UserName = "guest",
    Password = "guest",
    ClientProvidedName = "ReliabilitySecondOrdersConsumer"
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

// Consume messages
const int maxRetries = 2;
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (sender, arguments) =>
{
    var retryCount = 0;
    if (arguments.BasicProperties.Headers is not null
    && arguments.BasicProperties.Headers.TryGetValue("x-retry-count", out var value)
    && value is not null)
    {
        retryCount = Convert.ToInt32(value);
    }

    try
    {
        var body = arguments.Body.ToArray();
        var message = Encoding.UTF8.GetString(body);
        var order = JsonSerializer.Deserialize<Order>(message);

        if (order is null || string.IsNullOrWhiteSpace(order.orderName) || string.IsNullOrWhiteSpace(order.description))
        {
            Console.WriteLine($"Invalid order {order?.orderId}. Sending to dead letter exchange");
            await channel.BasicNackAsync(arguments.DeliveryTag, multiple: false, requeue: false);
            return;
        }

        if (order.orderId % 4 == 0)
        {
            throw new InvalidOperationException($"Transient Error for orderId {order.orderId}");
        }

        Console.WriteLine($"Processed order {order.orderId}");
        await channel.BasicAckAsync(arguments.DeliveryTag, multiple: false);
    }
    catch (Exception ex)
    {
        Console.WriteLine($"Error - {ex.Message}. Retry - {retryCount}/{maxRetries}");

        if (retryCount < maxRetries)
        {
            await Task.Delay(TimeSpan.FromSeconds(Math.Pow(2, retryCount)));
            var headers = arguments.BasicProperties.Headers is null
                ? new Dictionary<string, object?>()
                : new Dictionary<string, object?>(arguments.BasicProperties.Headers);
            headers["x-retry-count"] = retryCount + 1;

            await channel.BasicPublishAsync(exchangeName, routingKey, body: arguments.Body, mandatory: true,
                basicProperties: new BasicProperties
                {
                    Persistent = true,
                    ContentType = "application/json",
                    Headers = headers
                });
            await channel.BasicAckAsync(arguments.DeliveryTag, multiple: false);
            return;
        }

        Console.WriteLine("Retries exhausted. Sending to dead letter exchange");
        await channel.BasicNackAsync(arguments.DeliveryTag, multiple: false, requeue: false);
    }
};

var consumerTag = await channel.BasicConsumeAsync(queueName, autoAck: false, consumer: consumer);
Console.WriteLine("Press Enter to stop");
Console.ReadLine();
await channel.BasicCancelAsync(consumerTag);

public record Order(int orderId, string orderName, string description);