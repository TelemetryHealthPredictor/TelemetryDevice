namespace TelemetryDeviceV1.Services
{
    public sealed class CaptureHostedService : IHostedService
    {
        private readonly TDRuntimeService _runtime;

        public CaptureHostedService(TDRuntimeService runtime)
        {
            _runtime = runtime;
        }

        public async Task StartAsync(CancellationToken ct)
        {
            await _runtime.StartAsync();
        }

        public async Task StopAsync(CancellationToken ct)
        {
            if (_runtime.IsRunning)
            {
                await _runtime.StopAsync();
            }
        }
    }
}
