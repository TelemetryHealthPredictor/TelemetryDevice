using ParameterDataLib;

namespace TelemetryDeviceV1.Dataflow.Stages
{
    public interface IDecoderStage
    {
        public IEnumerable<TelemetryFrame> Decode(byte[] data);
    }
}
