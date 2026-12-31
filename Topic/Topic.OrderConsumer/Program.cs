using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

var factory = new ConnectionFactory
{
    HostName = "localhost",
    Port = 5672,
    UserName = "guest",
    Password = "guest",
    ClientProvidedName = "TopicOrderConsumer"
};

using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();


string exchangeName = "TopicExchange";
string orderQueueName = "OrderQueue";


await channel.ExchangeDeclareAsync(exchangeName, ExchangeType.Topic, durable: true, autoDelete: false);
await channel.QueueDeclareAsync(orderQueueName, durable: true, exclusive: false, autoDelete: false, arguments: null);
await channel.QueueBindAsync(orderQueueName, exchangeName, "order.*");

var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (sender, args) =>
{
    try
    {
        var body = args.Body.ToArray();
        var message = Encoding.UTF8.GetString(body);
        Console.WriteLine($"Received message - {message}");
        await channel.BasicAckAsync(args.DeliveryTag, multiple: false);
    }
    catch (Exception ex)
    {
        Console.WriteLine($"Error - {ex.Message}");
        await channel.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: false);
    }
};

var consumerTag = await channel.BasicConsumeAsync(orderQueueName, autoAck: false, consumer: consumer);
Console.WriteLine("Press Enter to stop.");
Console.ReadLine();
await channel.BasicCancelAsync(consumerTag);