namespace TelemetryDeviceV1.Dataflow.Stages.Helpers
{
    public interface ITelemetryProducer
    {
        public long FailedImportDeliveries { get; }

        public void SendTelemetryAsync(string topicName, string jsonPayload);

        public void CountFailedDelivery(string topicName);

        public void Flush();

        public void FlushAll();
    }
}
