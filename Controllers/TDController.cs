using Microsoft.AspNetCore.Mvc;
using TelemetryDeviceV1.Dtos;
using TelemetryDeviceV1.Services;

namespace TelemetryDeviceV1.Controllers
{
    [ApiController]
    [Route("[controller]")]
    public class TDController : ControllerBase
    {
        private const long MaxImportBytes = 200_000_000;

        private readonly ITDRuntimeService _runtime;
        private readonly IImportService _importService;

        public TDController(ITDRuntimeService runtime, IImportService importService)
        {
            _runtime = runtime;
            _importService = importService;
        }

        [HttpPost("import")]
        [Consumes("multipart/form-data")]
        [RequestSizeLimit(MaxImportBytes)]
        [RequestFormLimits(MultipartBodyLengthLimit = MaxImportBytes)]
        public async Task<IActionResult> Import([FromForm] ImportRequest request, CancellationToken ct)
        {
            if (request.File is null || request.File.Length == 0)
            {
                return BadRequest("A non-empty Pcap file is required.");
            }

            try
            {
                await _importService.EnqueueAsync(request, ct);
                return Accepted();
            }
            catch (InvalidDataException ex)
            {
                return BadRequest(ex.Message);
            }
            catch (Exception ex)
            {
                return Problem(detail: ex.Message, statusCode: StatusCodes.Status500InternalServerError);
            }
        }

        [HttpPost("start")]
        public async Task<IActionResult> Start()
        {
            try
            {
                await _runtime.StartAsync();
                return Ok();
            }
            catch (InvalidOperationException ex)
            {
                return Conflict(ex.Message);
            }
            catch (Exception ex)
            {
                return Problem(detail: ex.Message, statusCode: StatusCodes.Status503ServiceUnavailable);
            }
        }

        [HttpPost("stop")]
        public async Task<IActionResult> Stop()
        {
            try
            {
                await _runtime.StopAsync();
                return Ok();
            }
            catch (InvalidOperationException ex)
            {
                return Conflict(ex.Message);
            }
            catch (Exception ex)
            {
                return Problem(detail: ex.Message, statusCode: StatusCodes.Status500InternalServerError);
            }
        }

        [HttpGet("status")]
        public IActionResult GetStatus()
        {
            return Ok(new { isRunning = _runtime.IsRunning });
        }
    }
}
