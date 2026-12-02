using System.Text.Json;
using TelemetryDeviceV1.Dataflow.Stages.Helpers;
using TelemetryDeviceV1.Logging;

namespace TelemetryDeviceV1.Dataflow.Stages
{
    public class KafkaStage : IKafkaStage
    {
        private readonly TelemetryProducer _producer;

        private readonly ILoggerTD _logger;

        public KafkaStage(TelemetryProducer producer, DelayedLogger logger)
        {
            _producer = producer;

            _logger = logger;
        }

        public void FlushProducer()
        {
            _producer.Flush();
        }

        public void FlushAll()
        {
            _producer.FlushAll();
        }

        public long FailedDeliveries => _producer.FailedDeliveries;

        public void Transmit<T>(string topic, T message)
        {
            string json = JsonSerializer.Serialize(message);

            _producer.SendTelemetryAsync(topic, json);
        }
    }
}