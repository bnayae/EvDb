using Microsoft.AspNetCore.Mvc;
using System.Threading.Channels;

namespace EvDb.StressTestsWebApi.Controllers;

[ApiController]
[Route("[controller]")]
public class StressController : ControllerBase
{
    private readonly ILogger<StressController> _logger;
    private readonly Channel<StressOptions> _channel;

    public StressController(
        ILogger<StressController> logger,
        Channel<StressOptions> channel)
    {
        _logger = logger;
        _channel = channel;
    }

    [HttpPost]
    public async Task PostAsync([FromBody] StressOptions options)
    {
        await _channel.Writer.WriteAsync(options);
        // StreamPrefix comes from the request body: strip line breaks so it cannot forge a log line.
        string streamPrefix = options.StreamPrefix.Replace("\r", string.Empty).Replace("\n", string.Empty);
        _logger.LogInformation(
            "Schedule: {WriteCycleCount} cycles, {StreamsCount} streams, {DegreeOfParallelismPerStream} parallel per stream, batch {BatchSize}, prefix {StreamPrefix}",
            options.WriteCycleCount,
            options.StreamsCount,
            options.DegreeOfParallelismPerStream,
            options.BatchSize,
            streamPrefix);
    }
}
