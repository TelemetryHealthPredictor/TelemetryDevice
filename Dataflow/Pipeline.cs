using System.Threading.Tasks.Dataflow;
using SharpPcap;
using TelemetryDeviceV1.Dataflow.Abstractions;
using TelemetryDeviceV1.Dataflow.Stages;

namespace TelemetryDeviceV1.Dataflow
{
    public class Pipeline : IPacketHandler
    {
        private readonly ITargetBlock<RawCapture> _entryBlock;
        private readonly IKafkaStage _kafkaStage;
        public Task Completion { get; init; }

        public Pipeline(ITargetBlock<RawCapture> entryBlock, Task completion, IKafkaStage kafkaStage)
        {
            _entryBlock = entryBlock ?? throw new ArgumentNullException(nameof(entryBlock));
            Completion = completion ?? throw new ArgumentNullException(nameof(completion));
            _kafkaStage = kafkaStage ?? throw new ArgumentNullException(nameof(kafkaStage));
        }

        public void HandlePacket(RawCapture packet)
        {
            _entryBlock.Post(packet);
        }

        /// <summary>
        /// For imports: waits while the (bounded) entry block is full, so the caller reads no faster than Kafka sends.
        /// </summary>
        /// <exception cref="InvalidOperationException">The pipeline completed or faulted and won't take more packets.</exception>
        public async Task SendPacketAsync(RawCapture packet)
        {
            if (!await _entryBlock.SendAsync(packet))
            {
                throw new InvalidOperationException("The pipeline stopped accepting packets.");
            }
        }

        public void Complete()
        {
            _entryBlock.Complete();
            _kafkaStage.FlushProducer();
        }

        /// <summary>Waits until every message this producer queued is delivered or has failed.</summary>
        public void FlushAll()
        {
            _kafkaStage.FlushAll();
        }

        /// <summary>Messages Kafka reported as not delivered since startup (shared producer).</summary>
        public long FailedDeliveries => _kafkaStage.FailedDeliveries;

        public void Fault(Exception ex)
        {
            _entryBlock.Fault(ex);
        }
    }
}
