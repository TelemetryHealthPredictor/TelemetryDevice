using TelemetryDeviceV1.Config;
using TelemetryDeviceV1.Dataflow;
using TelemetryDeviceV1.Dataflow.Stages;
using TelemetryDeviceV1.Dataflow.Stages.Helpers;
using TelemetryDeviceV1.ICD;
using TelemetryDeviceV1.Services;
using TelemetryDeviceV1.Sniffing.Helpers;

namespace TelemetryDeviceV1.Setup
{
    public static class WebApplicationBuilderExtensions
    {
        public static WebApplicationBuilder AddAppServices(this WebApplicationBuilder builder)
        {
            builder.Services.AddControllers();

            builder.Services.Configure<CaptureConfig>
                (builder.Configuration.GetSection(nameof(CaptureConfig)));

            builder.Services.Configure<KafkaConfig>
                (builder.Configuration.GetSection(nameof(KafkaConfig)));

            builder.Services.AddSingleton<IIcdDeserializer, IcdDeserializer>();

            builder.Services.AddSingleton<ICaptureDeviceService, CaptureDeviceService>();
            builder.Services.AddSingleton<ITelemetryProducer, TelemetryProducer>();

            builder.Services.AddSingleton<IBuilderStage, BuilderStage>();
            builder.Services.AddSingleton<IDecoderStage, DecoderStage>();
            builder.Services.AddSingleton<IKafkaStage, KafkaStage>();

            builder.Services.AddSingleton<IPipelineBuilder, PipelineBuilder>();

            builder.Services.AddSingleton<ITDRuntimeService, TDRuntimeService>();
            builder.Services.AddHostedService<CaptureHostedService>();

            builder.Services.AddSingleton<IImportFileStorage, ImportFileStorage>();
            builder.Services.AddSingleton<IImportService, ImportService>();

            return builder;
        }
    }
}
