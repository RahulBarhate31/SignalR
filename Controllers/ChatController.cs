using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.SignalR;
using SignalRDemo.Hubs;

namespace SignalRDemo.Controllers
{
    [ApiController]
    [Route("api/[controller]")]
    public class ChatController : ControllerBase
    {
        private readonly IHubContext<ChatHub> _hubContext;

        public ChatController(IHubContext<ChatHub> hubContext)
        {
            _hubContext = hubContext;
        }

        [HttpPost("broadcast")]
        public async Task<IActionResult> BroadcastMessage([FromBody] BroadcastRequest request)
        {
            await _hubContext.Clients.All.SendAsync("ReceiveMessage", "System", request.Message, DateTime.Now);
            return Ok();
        }

        [HttpPost("room/{room}/message")]
        public async Task<IActionResult> SendRoomMessage(string room, [FromBody] MessageRequest request)
        {
            await _hubContext.Clients.Group(room).SendAsync("ReceiveMessage", "System", request.Message, DateTime.Now);
            return Ok();
        }
    }

    public class BroadcastRequest
    {
        public string Message { get; set; } = string.Empty;
    }

    public class MessageRequest
    {
        public string Message { get; set; } = string.Empty;
    }
}