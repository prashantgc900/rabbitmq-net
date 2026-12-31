using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

var factory = new ConnectionFactory
{
    HostName = "localhost",
    Port = 5672,
    UserName = "guest",
    Password = "guest",
    ClientProvidedName = "FanoutConsumer2"
};

using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

// Declare and bind exchange and queue
string exchangeName = "FanoutExchange";
string queueName = "Consumer2Queue";
await channel.ExchangeDeclareAsync(exchangeName, ExchangeType.Fanout, durable: true);
await channel.QueueDeclareAsync(queueName, exclusive: false, durable: true, autoDelete: false, arguments: null);
await channel.QueueBindAsync(queueName, exchangeName, string.Empty);

// Consume Message
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (sender, args) =>
{
    try
    {
        var body = args.Body.ToArray();
        string message = Encoding.UTF8.GetString(body);
        Console.WriteLine($"Received message - {message}");
        await channel.BasicAckAsync(args.DeliveryTag, multiple: false);
    }
    catch (Exception ex)
    {
        Console.WriteLine($"Error - {ex.Message}");
        await channel.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: false);
    }
};

var consumerTag = await channel.BasicConsumeAsync(queueName, autoAck: false, consumer: consumer);
Console.WriteLine("Press enter to stop.");
Console.ReadLine();
await channel.BasicCancelAsync(consumerTag);

