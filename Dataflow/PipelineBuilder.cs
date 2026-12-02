using System.Threading.Tasks.Dataflow;
using Microsoft.Extensions.Options;
using ParameterDataLib;
using ParameterDataLib.Enums;
using SharpPcap;
using TelemetryDeviceV1.Config;
using TelemetryDeviceV1.Dataflow.Stages;

namespace TelemetryDeviceV1.Dataflow
{
    public class PipelineBuilder
    {
        // Packets each import block may hold before the stage before it has to wait
        private const int ImportBlockCapacity = 10_000;

        private readonly IBuilderStage _builder;
        private readonly IDecoderStage _decoder;
        private readonly IKafkaStage _kafka;

        private readonly string _liveTopic;
        private readonly string _importTopic;

        public PipelineBuilder(IBuilderStage builder, IDecoderStage decoder, IKafkaStage kafka, IOptions<KafkaConfig> kafkaOptions)
        {
            _builder = builder;
            _decoder = decoder;
            _kafka = kafka;

            _liveTopic = kafkaOptions.Value.TopicName;
            _importTopic = kafkaOptions.Value.ImportTopicName;
        }

        /// <param name="mode">Live sends TelemetryFrames to the live topic; Import wraps them and sends to the import topic.</param>
        /// <param name="validity">Only used in Import mode: applies to the whole imported flight.</param>
        public Pipeline Build(PipelineMode mode, FlightValidity validity = FlightValidity.Unknown)
        {
            // Import: bounded blocks, so a Kafka block waiting on a full producer queue stops the
            // decoder and builder too, and Pipeline.SendPacketAsync makes the file reader wait.
            // Live: unbounded, because the sniffer's callback can't wait and a full block would drop packets.
            int capacity = mode == PipelineMode.Import ? ImportBlockCapacity : DataflowBlockOptions.Unbounded;

            TransformBlock<RawCapture, byte[]> builderBlock = new
            (
                _builder.Build,
                new ExecutionDataflowBlockOptions()
                {
                    MaxDegreeOfParallelism = Environment.ProcessorCount,
                    EnsureOrdered = true,
                    BoundedCapacity = capacity
                }
            );

            TransformManyBlock<byte[], TelemetryFrame> decoderBlock = new
            (
                _decoder.Decode,
                new ExecutionDataflowBlockOptions()
                {
                    MaxDegreeOfParallelism = Environment.ProcessorCount,
                    EnsureOrdered = true,
                    BoundedCapacity = capacity
                }
            );

            Action<TelemetryFrame> transmit = mode switch
            {
                PipelineMode.Live => frame => _kafka.Transmit(_liveTopic, frame),

                PipelineMode.Import => frame => _kafka.Transmit(_importTopic, new ImportTelemetryFrame
                {
                    Frame = frame,
                    Validity = validity
                }),

                _ => throw new ArgumentOutOfRangeException(nameof(mode), mode, "Unknown pipeline mode.")
            };

            ActionBlock<TelemetryFrame> kafkaBlock = new
            (
                transmit,
                new ExecutionDataflowBlockOptions()
                {
                    MaxDegreeOfParallelism = 1,
                    BoundedCapacity = capacity
                }
            );

            DataflowLinkOptions options = new DataflowLinkOptions()
            {
                PropagateCompletion = true
            };

            builderBlock.LinkTo(decoderBlock, options, result => result != null);
            decoderBlock.LinkTo(kafkaBlock, options);

            // Discard only the nulls (packets that aren't telemetry). Without the predicate, a packet the
            // bounded decoder postpones (because it's full) would be offered here next and silently dropped.
            builderBlock.LinkTo(DataflowBlock.NullTarget<byte[]>(), result => result == null);

            return new Pipeline
                (
                    entryBlock: builderBlock,
                    completion: kafkaBlock.Completion,
                    kafkaStage: _kafka
                );
        }
    }
}
