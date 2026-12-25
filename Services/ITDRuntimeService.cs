namespace TelemetryDeviceV1.Services
{
    public interface ITDRuntimeService
    {
        public bool IsRunning { get; }

        public Task StartAsync();

        public Task StopAsync();
    }
}
