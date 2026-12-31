using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

var factory = new ConnectionFactory
{
    HostName = "localhost",
    UserName = "guest",
    Password = "guest",
    ClientProvidedName = "DirectBillingConsumer"
};

// Creating connection and channel
using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

// Define exchange, queue and routingKey
string exchangeName = "DirectExchange";
string billingQueue = "BillingQueue";
string billingRoutingKey = "direct-billing";

// Declare and bind
await channel.ExchangeDeclareAsync(exchangeName, ExchangeType.Direct, durable: true);
await channel.QueueDeclareAsync(billingQueue, exclusive: false, autoDelete: false, durable: true, arguments: null);
await channel.QueueBindAsync(billingQueue, exchangeName, billingRoutingKey);

// Consume message
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (sender, args) =>
{
    try
    {
        var body = args.Body.ToArray();
        string message = Encoding.UTF8.GetString(body);
        Console.WriteLine($"Received message - {message}");

        await channel.BasicAckAsync(args.DeliveryTag, false);
    }
    catch (Exception ex)
    {
        Console.WriteLine($"Error - {ex.Message}");
        await channel.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: false);
    }
};

var consumerTag = await channel.BasicConsumeAsync(billingQueue, autoAck: false, consumer: consumer);
Console.WriteLine("Press Enter to stop.");
Console.ReadLine();
await channel.BasicCancelAsync(consumerTag);