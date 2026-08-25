using Microsoft.AspNetCore.SignalR;
using System.Collections.Concurrent;

namespace SignalRDemo.Hubs
{
    public class ChatHub : Hub
    {
        // Store connected users and their rooms
        private static readonly ConcurrentDictionary<string, UserConnection> _connections = new();
        private static readonly ConcurrentDictionary<string, List<string>> _roomUsers = new();

        public async Task JoinRoom(string username, string room)
        {
            // Add user to connection tracking
            _connections[Context.ConnectionId] = new UserConnection { Username = username, Room = room };

            // Add user to room tracking
            if (!_roomUsers.ContainsKey(room))
            {
                _roomUsers[room] = new List<string>();
            }
            _roomUsers[room].Add(username);

            // Join SignalR group
            await Groups.AddToGroupAsync(Context.ConnectionId, room);

            // Notify room about new user
            await Clients.Group(room).SendAsync("UserJoined", username);

            // Send updated user list to room
            await Clients.Group(room).SendAsync("UsersInRoom", _roomUsers[room]);

            // Send welcome message to user
            await Clients.Caller.SendAsync("ReceiveMessage", "System", $"Welcome to {room}!", DateTime.Now);
        }

        public async Task SendMessage(string message)
        {
            if (_connections.TryGetValue(Context.ConnectionId, out var userConnection))
            {
                await Clients.Group(userConnection.Room).SendAsync("ReceiveMessage",
                    userConnection.Username, message, DateTime.Now);
            }
        }

        public async Task SendTypingIndicator(bool isTyping)
        {
            if (_connections.TryGetValue(Context.ConnectionId, out var userConnection))
            {
                await Clients.OthersInGroup(userConnection.Room).SendAsync("UserTyping",
                    userConnection.Username, isTyping);
            }
        }

        public async Task SendPrivateMessage(string targetUser, string message)
        {
            if (_connections.TryGetValue(Context.ConnectionId, out var senderConnection))
            {
                var targetConnection = _connections.Values.FirstOrDefault(c => c.Username == targetUser);
                if (targetConnection != null)
                {
                    var targetConnectionId = _connections.FirstOrDefault(c => c.Value == targetConnection).Key;
                    await Clients.Client(targetConnectionId).SendAsync("ReceivePrivateMessage",
                        senderConnection.Username, message, DateTime.Now);
                }
            }
        }

        public override async Task OnDisconnectedAsync(Exception? exception)
        {
            if (_connections.TryRemove(Context.ConnectionId, out var userConnection))
            {
                // Remove user from room tracking
                if (_roomUsers.ContainsKey(userConnection.Room))
                {
                    _roomUsers[userConnection.Room].Remove(userConnection.Username);
                    if (_roomUsers[userConnection.Room].Count == 0)
                    {
                        _roomUsers.TryRemove(userConnection.Room, out _);
                    }
                    else
                    {
                        // Send updated user list to room
                        await Clients.Group(userConnection.Room).SendAsync("UsersInRoom", _roomUsers[userConnection.Room]);
                    }
                }

                // Notify room about user leaving
                await Clients.Group(userConnection.Room).SendAsync("UserLeft", userConnection.Username);
            }

            await base.OnDisconnectedAsync(exception);
        }

        // Get active rooms
        public async Task GetActiveRooms()
        {
            var activeRooms = _roomUsers.Keys.ToList();
            await Clients.Caller.SendAsync("ActiveRooms", activeRooms);
        }
    }

    public class UserConnection
    {
        public string Username { get; set; } = string.Empty;
        public string Room { get; set; } = string.Empty;
    }
}