using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using EvDb.Core;
using FakeItEasy;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using static EvDb.IntegrationTests.Sinks.SinkBaggageTestHelper;

namespace EvDb.IntegrationTests.Sinks;

/// <summary>
/// D14: the SNS and SQS sinks forward the stored baggage, while traceparent
/// is the sink's own publish span. Uses fake AWS clients (no LocalStack harness exists).
/// </summary>
public class AwsSinkBaggageTests
{
    [Fact]
    public async Task SNS_Publishes_stored_baggage()
    {
        using var listener = ListenToAll();
        EvDbMessage message = CreateStoredMessage(out string storedTraceParent);

        var client = A.Fake<IAmazonSimpleNotificationService>();
        A.CallTo(() => client.ListTopicsAsync(A<CancellationToken>._))
            .Returns(new ListTopicsResponse { Topics = new List<Topic>() });
        A.CallTo(() => client.CreateTopicAsync(A<CreateTopicRequest>._, A<CancellationToken>._))
            .Returns(new CreateTopicResponse { TopicArn = "arn:aws:sns:us-east-1:000000000000:baggage-test", HttpStatusCode = System.Net.HttpStatusCode.OK });
        PublishRequest? captured = null;
        A.CallTo(() => client.PublishAsync(A<PublishRequest>._, A<CancellationToken>._))
            .Invokes((PublishRequest r, CancellationToken _) => captured = r)
            .Returns(new PublishResponse { MessageId = "1", HttpStatusCode = System.Net.HttpStatusCode.OK });

        var sink = Build(r => r.SendToSNS(client, $"baggage-test-{Guid.NewGuid():N}"));
        await sink.PublishMessageToSinkAsync(message, null, CancellationToken.None);

        Assert.NotNull(captured);
        Assert.Contains("tenant=t1", captured!.MessageAttributes["baggage"].StringValue);
        string published = captured.MessageAttributes["traceparent"].StringValue;
        Assert.NotEmpty(published);
        Assert.NotEqual(storedTraceParent, published); // the sink's own publish span
    }

    [Fact]
    public async Task SQS_Publishes_stored_baggage()
    {
        using var listener = ListenToAll();
        EvDbMessage message = CreateStoredMessage(out string storedTraceParent);

        var client = A.Fake<IAmazonSQS>();
        SendMessageRequest? captured = null;
        A.CallTo(() => client.SendMessageAsync(A<SendMessageRequest>._, A<CancellationToken>._))
            .Invokes((SendMessageRequest r, CancellationToken _) => captured = r)
            .Returns(new SendMessageResponse { MessageId = "1", HttpStatusCode = System.Net.HttpStatusCode.OK });

        var sink = Build(r => r.SendToSQS(client, "baggage-test-queue"));
        await sink.PublishMessageToSinkAsync(message, null, CancellationToken.None);

        Assert.NotNull(captured);
        Assert.Contains("tenant=t1", captured!.MessageAttributes["baggage"].StringValue);
        string published = captured.MessageAttributes["traceparent"].StringValue;
        Assert.NotEmpty(published);
        Assert.NotEqual(storedTraceParent, published);
    }
}
