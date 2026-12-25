using Confluent.Kafka;
using Microsoft.Extensions.Options;
using TelemetryDeviceV1.Config;

namespace TelemetryDeviceV1.Dataflow.Stages.Helpers
{
    public class TelemetryProducer : ITelemetryProducer
    {
        private const long PollWaitTime = 0;
        private const long FlushWaitTime = 10;

        private readonly string bootstrapServers;
        private readonly string _importTopic;

        private readonly IProducer<string, string> _producer;

        private readonly ILogger<TelemetryProducer> _logger;

        private static readonly TimeSpan _queueFullWait = TimeSpan.FromMilliseconds(100);

        private long _failedImportDeliveries;

        public long FailedImportDeliveries => Interlocked.Read(ref _failedImportDeliveries);

        public TelemetryProducer(IOptions<KafkaConfig> options, ILogger<TelemetryProducer> logger)
        {
            bootstrapServers = options.Value.BootstrapServers;
            _importTopic = options.Value.ImportTopicName;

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
                    _producer.Poll(_queueFullWait);
                }
            }

            _producer.Poll(new TimeSpan(PollWaitTime));
        }

        public void CountFailedDelivery(string topicName)
        {
            if (topicName == _importTopic)
            {
                Interlocked.Increment(ref _failedImportDeliveries);
            }
        }

        private void DeliveryHandler(DeliveryReport<string, string> report)
        {
            if (report.Error.IsError)
            {
                CountFailedDelivery(report.Topic);
                _logger.LogError("Delivery to {Topic} failed: {Reason}", report.Topic, report.Error.Reason);
            }
        }

        public void Flush()
        {
            _producer.Flush(TimeSpan.FromSeconds(FlushWaitTime));
        }

        public void FlushAll()
        {
            while (_producer.Flush(TimeSpan.FromSeconds(FlushWaitTime)) > 0)
            {
            }
        }
    }
}
