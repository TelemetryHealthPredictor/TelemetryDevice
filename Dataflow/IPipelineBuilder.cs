using ParameterDataLib.Enums;

namespace TelemetryDeviceV1.Dataflow
{
    public interface IPipelineBuilder
    {
        public Pipeline Build(PipelineMode mode, FlightValidity validity = FlightValidity.Unknown);
    }
}
