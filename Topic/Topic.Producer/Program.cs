using RabbitMQ.Client;
using System.Text;

var factory = new ConnectionFactory
{
    HostName = "localhost",
    Port = 5672,
    UserName = "guest",
    Password = "guest",
    ClientProvidedName = "TopicProducer"
};

using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, 
    publisherConfirmationTrackingEnabled: true)
    );


string exchangeName = "TopicExchange";
string orderQueueName = "OrderQueue";
string allOrderQueueName = "AllOrderQueue";
string paymentQueueName = "PaymentQueue";


await channel.ExchangeDeclareAsync(exchangeName, ExchangeType.Topic, durable: true, autoDelete: false);
await channel.QueueDeclareAsync(orderQueueName, durable: true, exclusive: false, autoDelete: false, arguments: null);
await channel.QueueDeclareAsync(allOrderQueueName, durable: true, exclusive: false, autoDelete: false, arguments: null);
await channel.QueueDeclareAsync(paymentQueueName, durable: true, exclusive: false, autoDelete: false, arguments: null);


await channel.QueueBindAsync(orderQueueName, exchangeName, "order.*");
await channel.QueueBindAsync(allOrderQueueName, exchangeName, "order.#");
await channel.QueueBindAsync(paymentQueueName, exchangeName, "payment.#");

await PublishMessageAsync("order.created", "Order Created");
await PublishMessageAsync("order.updated", "Order updated");
await PublishMessageAsync("order.deleted", "Order Deleted");
await PublishMessageAsync("order.eu.created", "EU Order Created");
await PublishMessageAsync("order.eu.updated", "EU Order updated");
await PublishMessageAsync("order.eu.deleted", "EU Order Deleted");
await PublishMessageAsync("payment.created", "Payment Created");
await PublishMessageAsync("payment.accepted", "Payment Accepted");
await PublishMessageAsync("payment.declined", "Payment Declined");

async Task PublishMessageAsync(string routingKey, string message)
{
    var body = Encoding.UTF8.GetBytes(message);
    await channel.BasicPublishAsync(exchangeName, routingKey, mandatory: true, body: body, basicProperties: new BasicProperties { Persistent = true });
}