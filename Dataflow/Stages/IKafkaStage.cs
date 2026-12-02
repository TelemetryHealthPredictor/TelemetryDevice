namespace TelemetryDeviceV1.Dataflow.Stages
{
    public interface IKafkaStage
    {
        public void Transmit<T>(string topic, T message);

        public void FlushProducer();

        /// <summary>Waits until every queued message is delivered or has failed.</summary>
        public void FlushAll();

        /// <summary>Messages Kafka reported as not delivered since startup.</summary>
        public long FailedDeliveries { get; }
    }
}
