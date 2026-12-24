using System.Threading.Tasks.Dataflow;
using Microsoft.Extensions.Options;
using ParameterDataLib;
using ParameterDataLib.Enums;
using SharpPcap;
using TelemetryDeviceV1.Config;
using TelemetryDeviceV1.Dataflow.Stages;

namespace TelemetryDeviceV1.Dataflow
{
    public class PipelineBuilder : IPipelineBuilder
    {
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

        public Pipeline Build(PipelineMode mode, FlightValidity validity = FlightValidity.Unknown)
        {
            int capacity = mode == PipelineMode.Import ? ImportBlockCapacity : DataflowBlockOptions.Unbounded;

            ExecutionDataflowBlockOptions execOptions = new ExecutionDataflowBlockOptions()
            {
                MaxDegreeOfParallelism = Environment.ProcessorCount,
                EnsureOrdered = true,
                BoundedCapacity = capacity
            };

            TransformBlock<RawCapture, byte[]> builderBlock = new
            (
                _builder.Build,
                execOptions
            );

            TransformManyBlock<byte[], TelemetryFrame> decoderBlock = new
            (
                _decoder.Decode,
                execOptions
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
