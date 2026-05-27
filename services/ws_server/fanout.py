"""Cross-node fanout documentation.

How it works:
  Node A consumes social.inbox.message_received for org_id=abc
    -> sio.emit("new_message", payload, room="org:abc")
    -> socketio.AsyncRedisManager publishes to Redis channel
  Node B holds the Socket.IO connection for a user in org:abc
    -> Redis adapter on Node B receives from channel
    -> delivers to browser — transparent to client

No application-level user_id -> sid mapping needed.
Rooms + Redis adapter handle routing across nodes.
"""
