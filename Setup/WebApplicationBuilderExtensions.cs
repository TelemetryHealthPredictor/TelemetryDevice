using TelemetryDeviceV1.Config;
using TelemetryDeviceV1.Dataflow;
using TelemetryDeviceV1.Dataflow.Stages;
using TelemetryDeviceV1.Dataflow.Stages.Helpers;
using TelemetryDeviceV1.ICD;
using TelemetryDeviceV1.Logging;
using TelemetryDeviceV1.Services;
using TelemetryDeviceV1.Sniffing.Helpers;

namespace TelemetryDeviceV1.Setup
{
    public static class WebApplicationBuilderExtensions
    {
        public static WebApplicationBuilder RegisterServices(this WebApplicationBuilder builder)
        {
            builder.Services.AddControllers();

            builder.Services.Configure<CaptureConfig>
                (builder.Configuration.GetSection(nameof(CaptureConfig)));

            builder.Services.Configure<KafkaConfig>
                (builder.Configuration.GetSection(nameof(KafkaConfig)));

            builder.Services.AddSingleton<ConsoleLogger>();
            builder.Services.AddSingleton<CountingLogger>();
            builder.Services.AddSingleton<DelayedLogger>();

            builder.Services.AddSingleton<IcdDeserializer>();

            builder.Services.AddSingleton<CaptureDeviceService>();
            builder.Services.AddSingleton<TelemetryProducer>();

            builder.Services.AddSingleton<IBuilderStage, BuilderStage>();
            builder.Services.AddSingleton<IDecoderStage, DecoderStage>();
            builder.Services.AddSingleton<IKafkaStage, KafkaStage>();

            builder.Services.AddSingleton<PipelineBuilder>();

            builder.Services.AddSingleton<TDRuntimeService>();
            builder.Services.AddHostedService<CaptureHostedService>();

            builder.Services.AddSingleton<ImportFileStorage>();
            builder.Services.AddSingleton<ImportService>();

            return builder;
        }
    }
}
