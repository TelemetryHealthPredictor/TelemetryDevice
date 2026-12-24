namespace TelemetryDeviceV1.Services
{
    public sealed class CaptureHostedService : IHostedService
    {
        private readonly ITDRuntimeService _runtime;

        public CaptureHostedService(ITDRuntimeService runtime)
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
