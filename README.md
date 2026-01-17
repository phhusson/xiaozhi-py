# XiaoZhi WebSocket Server

This is a Python implementation of the WebSocket server for the XiaoZhi protocol as documented in `xiaozhi-esp32/websocket.md`.

## Features

- **WebSocket Server**: Runs on port 9010 with path `/xiaozhi/v1/`
- **Protocol Support**: Implements the XiaoZhi WebSocket protocol
- **Message Handling**: Supports all major message types (hello, listen, abort, mcp, etc.)
- **Session Management**: Tracks active device sessions
- **Audio Support**: Handles binary Opus audio data

## Requirements

- Python 3.7+
- `websockets` library

## Installation

```bash
pip install -r requirements.txt
```

## Usage

### Starting the Server

```bash
python websocket_server.py
```

The server will start on `ws://0.0.0.0:9010/xiaozhi/v1/`

### Running the Test Client

```bash
python test_client.py
```

This will connect to the server and send sample messages to test the protocol.

## Protocol Implementation

The server implements the following aspects of the XiaoZhi WebSocket protocol:

### 1. Connection & Authentication

- Accepts WebSocket connections on port 9010
- Validates required headers:
  - `Authorization`: Bearer token
  - `Protocol-Version`: Protocol version
  - `Device-Id`: Device MAC address
  - `Client-Id`: Software-generated UUID

### 2. Message Types

#### Device → Server

- **hello**: Initial handshake message
- **listen**: Start/stop listening or wake word detection
- **abort**: Abort current operation
- **mcp**: IoT control messages (JSON-RPC)
- **Binary**: Opus audio data

#### Server → Device

- **hello**: Handshake response with session ID
- **mcp**: IoT control responses
- **Binary**: Opus audio data (echo in test mode)

### 3. Session Management

- Each connection gets a unique session ID
- Tracks device state (connected, listening, speaking)
- Handles connection lifecycle and cleanup

## Architecture

### Main Components

1. **WebSocketServer**: Main server class that handles connections
2. **WebSocketSession**: Represents an individual device session
3. **Message Handlers**: Methods for processing different message types

### Key Features

- **Asynchronous**: Uses asyncio for high performance
- **Logging**: Comprehensive logging for debugging
- **Error Handling**: Graceful handling of connection issues
- **Extensible**: Easy to add new message types and functionality

## Testing

The `test_client.py` provides a comprehensive test that:

1. Connects with proper headers
2. Sends hello message and validates response
3. Tests listen start/stop functionality
4. Sends simulated audio data
5. Tests wake word detection
6. Tests MCP IoT control messages
7. Tests abort functionality

## Future Enhancements

- Add support for TTS/STT messages
- Implement audio processing pipeline
- Add authentication validation
- Support multiple protocol versions
- Add metrics and monitoring
- Implement session persistence

## License

This implementation is provided as a skeleton for the XiaoZhi protocol. Check the original protocol documentation for any licensing requirements.