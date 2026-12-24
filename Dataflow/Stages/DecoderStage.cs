using ParameterDataLib;
using TelemetryDeviceV1.Dataflow.Stages.Helpers;
using TelemetryDeviceV1.ICD;

namespace TelemetryDeviceV1.Dataflow.Stages
{
    public class DecoderStage : IDecoderStage
    {
        private readonly IIcdDeserializer _deserializer;

        private readonly ILogger<DecoderStage> _logger;

        public DecoderStage(IIcdDeserializer deserializer, ILogger<DecoderStage> logger)
        {
            _deserializer = deserializer;

            _logger = logger;
        }

        public IEnumerable<TelemetryFrame> Decode(byte[] data)
        {
            try
            {
                return [DecodeFrame(data)];
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Packet skipped: it could not be decoded");
                return [];
            }
        }

        private TelemetryFrame DecodeFrame(byte[] data)
        {
            PacketData packetData = new(data);

            List<ParameterData> result = [];

            foreach (IcdParameter icdParam in _deserializer.CorrelatorGroups[packetData.CorrelatorByte])
            {
                ParameterData paramData = packetData.GetParameterData(icdParam);

                if (paramData.Value > icdParam.Max || paramData.Value < icdParam.Min)
                {
                    if 
                    (
                        paramData.Name == "ABRK"
                        || paramData.Name == "AIL_1"
                        || paramData.Name == "AIL_2"
                        || paramData.Name == "SPL_1"
                        || paramData.Name == "SPL_2"
                        || paramData.Name == "LONP"
                    )
                    {
                        _logger.LogWarning("Parameter {Name} is outside its ICD range: {Value}", paramData.Name, paramData.Value);
                    }

                    continue;
                }

                result.Add(paramData);
            }

            return new TelemetryFrame
            {
                FlightId = packetData.FlightId,
                Batch = [.. result]
            };
        }
    }
}
