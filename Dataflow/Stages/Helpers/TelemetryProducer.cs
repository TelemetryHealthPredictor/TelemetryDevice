using Confluent.Kafka;
using Microsoft.Extensions.Options;
using TelemetryDeviceV1.Config;
using TelemetryDeviceV1.Logging;

namespace TelemetryDeviceV1.Dataflow.Stages.Helpers
{
    public class TelemetryProducer
    {
        private readonly string bootstrapServers;
        private readonly long pollWaitTime;
        private readonly long flushWaitTime;

        private readonly IProducer<string, string> _producer;

        private readonly ConsoleLogger _logger;

        private static readonly TimeSpan QueueFullWait = TimeSpan.FromMilliseconds(100);

        // Messages Kafka reported as not delivered (e.g. "Local: Message timed out"), since startup
        private long _failedDeliveries;

        public long FailedDeliveries => Interlocked.Read(ref _failedDeliveries);

        public TelemetryProducer(IOptions<KafkaConfig> options, ConsoleLogger logger)
        {
            bootstrapServers = options.Value.BootstrapServers;
            pollWaitTime = 0;
            flushWaitTime = 10;

            ProducerConfig config = new ProducerConfig
            {
                BootstrapServers = bootstrapServers,
                Acks = Acks.All,
                EnableIdempotence = true,
                LingerMs = 10,
                CompressionType = CompressionType.Lz4
            };

            _producer = new ProducerBuilder<string, string>(config).Build();

            _logger = logger;
        }

        public void SendTelemetryAsync(string topicName, string jsonPayload)
        {
            Message<string, string> message = new Message<string, string>
            {
                Value = jsonPayload
            };

            while (true)
            {
                try
                {
                    _producer.Produce(topicName, message, DeliveryHandler);
                    break;
                }
                catch (ProduceException<string, string> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
                {
                    // The local send queue is full: wait for Kafka to take some messages, then retry.
                    // This is what makes the caller (and, for imports, the whole pipeline) wait on Kafka.
                    _producer.Poll(QueueFullWait);
                }
            }

            _producer.Poll(new TimeSpan(pollWaitTime));
        }

        private void DeliveryHandler(DeliveryReport<string, string> report)
        {
            if (report.Error.IsError)
            {
                Interlocked.Increment(ref _failedDeliveries);
                _logger.Log(report.Error.Reason);
            }
        }

        public void Flush()
        {
            _producer.Flush(TimeSpan.FromSeconds(flushWaitTime));
        }

        /// <summary>
        /// Waits until every queued message is either delivered or has failed (message.timeout.ms bounds this).
        /// </summary>
        public void FlushAll()
        {
            while (_producer.Flush(TimeSpan.FromSeconds(flushWaitTime)) > 0)
            {
            }
        }
    }
}
