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
    ClientProvidedName = "ReliabilityDeadLetterConsumer"
};

using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

// Define names for exchange, queue and routing key
string deadExchangeName = "dead-letter-exchange";
string queueName = "dead-letter-queue";

// Declare and bind exchange and dead letter queue
await channel.ExchangeDeclareAsync(deadExchangeName, ExchangeType.Fanout, durable: true);
await channel.QueueDeclareAsync(queueName, durable: true, autoDelete: false, exclusive: false);
await channel.QueueBindAsync(queueName, deadExchangeName, string.Empty);

// Consume messages
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (sender, arguments) =>
{
    var body = arguments.Body.ToArray();
    var message = Encoding.UTF8.GetString(body);
    var order = JsonSerializer.Deserialize<Order>(message);

    Console.WriteLine($"Received order with orderId {order?.orderId} in dead letter exchange");
    await channel.BasicAckAsync(arguments.DeliveryTag, multiple: false);
};

var consumerTag = await channel.BasicConsumeAsync(queueName, autoAck: false, consumer: consumer);
Console.WriteLine("Press Enter to stop");
Console.ReadLine();
await channel.BasicCancelAsync(consumerTag);

public record Order(int orderId, string orderName, string description);
