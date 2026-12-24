using System.Text.Json;
using TelemetryDeviceV1.Dataflow.Stages.Helpers;

namespace TelemetryDeviceV1.Dataflow.Stages
{
    public class KafkaStage : IKafkaStage
    {
        private readonly ITelemetryProducer _producer;

        private readonly ILogger<KafkaStage> _logger;

        public KafkaStage(ITelemetryProducer producer, ILogger<KafkaStage> logger)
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

        public long FailedImportDeliveries => _producer.FailedImportDeliveries;

        public void Transmit<T>(string topic, T message)
        {
            try
            {
                string json = JsonSerializer.Serialize(message);

                _producer.SendTelemetryAsync(topic, json);
            }
            catch (Exception ex)
            {
                _producer.CountFailedDelivery(topic);
                _logger.LogError(ex, "Frame skipped: it could not be sent to {Topic}", topic);
            }
        }
    }
}