using System.Threading.Tasks.Dataflow;
using Microsoft.Extensions.Options;
using ParameterDataLib;
using SharpPcap;
using TelemetryDeviceV1.Config;
using TelemetryDeviceV1.Dataflow.Stages;

namespace TelemetryDeviceV1.Dataflow
{
    public class PipelineBuilder
    {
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
        /// <param name="isNormal">Only used in Import mode: marks the whole imported flight as normal or not.</param>
        public Pipeline Build(PipelineMode mode, bool isNormal = true)
        {
            TransformBlock<RawCapture, byte[]> builderBlock = new
            (
                _builder.Build,
                new ExecutionDataflowBlockOptions()
                {
                    MaxDegreeOfParallelism = Environment.ProcessorCount,
                    EnsureOrdered = true
                }
            );

            TransformManyBlock<byte[], TelemetryFrame> decoderBlock = new
            (
                _decoder.Decode,
                new ExecutionDataflowBlockOptions()
                {
                    MaxDegreeOfParallelism = Environment.ProcessorCount,
                    EnsureOrdered = true
                }
            );

            Action<TelemetryFrame> transmit = mode switch
            {
                PipelineMode.Live => frame => _kafka.Transmit(_liveTopic, frame),

                PipelineMode.Import => frame => _kafka.Transmit(_importTopic, new ImportTelemetryFrame
                {
                    Frame = frame,
                    IsNormal = isNormal
                }),

                _ => throw new ArgumentOutOfRangeException(nameof(mode), mode, "Unknown pipeline mode.")
            };

            ActionBlock<TelemetryFrame> kafkaBlock = new
            (
                transmit,
                new ExecutionDataflowBlockOptions()
                {
                    MaxDegreeOfParallelism = 1
                }
            );

            DataflowLinkOptions options = new DataflowLinkOptions()
            {
                PropagateCompletion = true
            };

            builderBlock.LinkTo(decoderBlock, options, result => result != null);
            decoderBlock.LinkTo(kafkaBlock, options);

            builderBlock.LinkTo(DataflowBlock.NullTarget<IEnumerable<byte>>());

            return new Pipeline
                (
                    entryBlock: builderBlock,
                    completion: kafkaBlock.Completion,
                    kafkaStage: _kafka
                );
        }
    }
}
