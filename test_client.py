#!/usr/bin/env python3
"""
Simple test client for the XiaoZhi WebSocket server
"""

import asyncio
import json
import websockets
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


async def test_client():
    """Test client that connects to the server and sends sample messages"""
    
    # Custom headers as per the protocol
    headers = {
        'Authorization': 'Bearer test_token',
        'Protocol-Version': '1',
        'Device-Id': 'test_device_123',
        'Client-Id': 'test_client_456'
    }
    
    uri = "ws://localhost:9010/xiaozhi/v1/"
    
    try:
        async with websockets.connect(uri, extra_headers=headers) as websocket:
            logger.info("Connected to server")
            
            # Send hello message
            hello_message = {
                "type": "hello",
                "version": 1,
                "features": {
                    "mcp": True
                },
                "transport": "websocket",
                "audio_params": {
                    "format": "opus",
                    "sample_rate": 16000,
                    "channels": 1,
                    "frame_duration": 60
                }
            }
            
            await websocket.send(json.dumps(hello_message))
            logger.info("Sent hello message")
            
            # Wait for hello response
            response = await websocket.recv()
            logger.info(f"Received hello response: {response}")
            
            # Send listen start message
            listen_message = {
                "session_id": "test_session",
                "type": "listen",
                "state": "start",
                "mode": "manual"
            }
            
            await websocket.send(json.dumps(listen_message))
            logger.info("Sent listen start message")
            
            # Send some binary audio data (simulated)
            audio_data = b"\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09" * 10  # Simulated Opus data
            await websocket.send(audio_data)
            logger.info(f"Sent {len(audio_data)} bytes of audio data")
            
            # Send wake word detected message
            wake_message = {
                "session_id": "test_session",
                "type": "listen",
                "state": "detect",
                "text": "你好小明"
            }
            
            await websocket.send(json.dumps(wake_message))
            logger.info("Sent wake word detected message")
            
            # Send MCP message
            mcp_message = {
                "session_id": "test_session",
                "type": "mcp",
                "payload": {
                    "jsonrpc": "2.0",
                    "method": "tools/call",
                    "params": {
                        "name": "self.light.set_rgb",
                        "arguments": {"r": 255, "g": 0, "b": 0}
                    },
                    "id": 1
                }
            }
            
            await websocket.send(json.dumps(mcp_message))
            logger.info("Sent MCP message")
            
            # Wait for MCP response
            mcp_response = await websocket.recv()
            logger.info(f"Received MCP response: {mcp_response}")
            
            # Send abort message
            abort_message = {
                "session_id": "test_session",
                "type": "abort",
                "reason": "test_complete"
            }
            
            await websocket.send(json.dumps(abort_message))
            logger.info("Sent abort message")
            
            # Wait a bit before closing
            await asyncio.sleep(1)
            
    except Exception as e:
        logger.error(f"Client error: {e}")


if __name__ == '__main__':
    asyncio.run(test_client())