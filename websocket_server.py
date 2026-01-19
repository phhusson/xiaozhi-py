#!/usr/bin/env python3
# /// script
# dependencies = [
#   "websockets",
#   "pocket-tts",
#   "pyogg"
# ]
# ///
"""
WebSocket Server for XiaoZhi Protocol

This server implements the WebSocket protocol as documented in xiaozhi-esp32/websocket.md
It handles connections on port 9010 with the path /xiaozhi/v1/
"""

import asyncio
import json
import sys
import logging
import uuid
import struct
from typing import Dict, Any, Optional, Tuple
import websockets
from websockets.asyncio.server import serve

from pocket_tts import TTSModel
import scipy.io.wavfile

import kroko_onnx

recognizer = kroko_onnx.OnlineRecognizer.from_transducer(
    model_path="Kroko-FR-Community-128-L-Streaming-001.data",
    num_threads=1,
    provider="cpu",
    sample_rate=16000,
    decoding_method="modified_beam_search",
    blank_penalty=0.0,
    enable_endpoint_detection=True,
    rule1_min_trailing_silence=2.4,
    rule2_min_trailing_silence=1.2,
    rule3_min_utterance_length=20.0,
)

tts_model = TTSModel.load_model()
voice_state = tts_model.get_state_for_audio_prompt(
    "/home/phh/tmp/glados-postcut-24k.wav"
)
audio = tts_model.generate_audio(voice_state, "Hello world, this is a test.")
# Audio is a 1D torch tensor containing PCM data.
scipy.io.wavfile.write("output.wav", tts_model.sample_rate, audio.numpy())

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    stream=sys.stderr,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class WebSocketSession:
    """Represents a WebSocket session with a device"""
    
    def __init__(self, websocket: websockets.WebSocketServerProtocol, headers: Dict[str, str]):
        self.websocket = websocket
        self.headers = headers
        self.session_id = str(uuid.uuid4())
        self.device_id = headers.get('Device-Id', 'unknown')
        self.client_id = headers.get('Client-Id', 'unknown')
        self.protocol_version = headers.get('Protocol-Version', '1')
        self.authorization = headers.get('Authorization', '')
        
        # Audio parameters negotiated during hello
        self.audio_params = {
            'format': 'opus',
            'sample_rate': 16000,
            'channels': 1,
            'frame_duration': 60
        }
        
        # Session state
        self.connected = False
        self.listening = False
        self.speaking = False
        
        self.file_output = open("hello.opus", "wb")
        self.opus_decoder = None
        
        logger.info(f"New session created: {self.session_id}")
        logger.info(f"Device: {self.device_id}, Client: {self.client_id}")
        logger.info(f"Protocol Version: {self.protocol_version}")
        self.kroko_stream = recognizer.create_stream()
    
    async def send_message(self, message: Dict[str, Any]):
        """Send a JSON message to the device"""
        try:
            await self.websocket.send(json.dumps(message))
            logger.debug(f"Sent message: {message}")
        except Exception as e:
            logger.error(f"Failed to send message: {e}")
    
    async def send_binary(self, data: bytes):
        """Send binary data (audio) to the device"""
        try:
            await self.websocket.send(data)
            logger.debug(f"Sent binary data: {len(data)} bytes")
        except Exception as e:
            logger.error(f"Failed to send binary data: {e}")
    
    async def handle_hello(self, message: Dict[str, Any]):
        # Validate required fields
        if 'transport' not in message or message['transport'] != 'websocket':
            logger.error("Invalid transport in hello message")
            return False
        
        # Update audio parameters if provided by device
        if 'audio_params' in message:
            self.audio_params.update(message['audio_params'])
        print("Got audio params", self.audio_params, file = sys.stderr)
        from pyogg import OpusDecoder
        self.opus_decoder = OpusDecoder()
        self.opus_decoder.set_channels(self.audio_params['channels'])
        self.opus_decoder.set_sampling_frequency(self.audio_params['sample_rate'])

        
        # Send hello response
        response = {
            'type': 'hello',
            'transport': 'websocket',
            'session_id': self.session_id,
            'audio_params': self.audio_params
        }
        
        await self.send_message(response)
        self.connected = True
        logger.info(f"Session {self.session_id} connected successfully")
        return True
    
    async def handle_listen(self, message: Dict[str, Any]):
        """Handle listen message from device"""
        if message.get('type') != 'listen':
            return False
        
        state = message.get('state', '')
        if state == 'start':
            self.listening = True
            logger.info(f"Session {self.session_id}: Listening started")
        elif state == 'stop':
            self.listening = False
            logger.info(f"Session {self.session_id}: Listening stopped")
        elif state == 'detect':
            wake_word = message.get('text', 'unknown')
            logger.info(f"Session {self.session_id}: Wake word detected: {wake_word}")
        
        return True
    
    async def handle_abort(self, message: Dict[str, Any]):
        """Handle abort message from device"""
        if message.get('type') != 'abort':
            return False
        
        reason = message.get('reason', 'unknown')
        logger.info(f"Session {self.session_id}: Abort requested - {reason}")
        
        # Stop any ongoing operations
        self.listening = False
        self.speaking = False
        
        return True
    
    async def handle_mcp(self, message: Dict[str, Any]):
        """Handle MCP (IoT control) message from device"""
        if message.get('type') != 'mcp':
            return False
        
        payload = message.get('payload', {})
        logger.info(f"Session {self.session_id}: MCP message received: {payload}")
        
        # Here you would process the MCP JSON-RPC message
        # For now, just acknowledge receipt
        response = {
            'session_id': self.session_id,
            'type': 'mcp',
            'payload': {
                'jsonrpc': '2.0',
                'id': payload.get('id', 1),
                'result': {
                    'content': [
                        {'type': 'text', 'text': 'acknowledged'}
                    ],
                    'isError': False
                }
            }
        }
        
        await self.send_message(response)
        return True
    
    async def handle_binary_data(self, data: bytes):
        """Handle binary data (audio) from device"""
        # In a real implementation, you would process the Opus audio data
        # For now, just log it
        logger.info(f"Session {self.session_id}: Received {len(data)} bytes of audio data")
        
        f = self.file_output
        res = self.opus_decoder.decode(bytearray(data))
        f.write(res)
        res = res.cast('h')
        res = list(res)
        res = [x / (32*1024) for x in res]
        
        self.kroko_stream.accept_waveform(self.audio_params['sample_rate'], res)
        while recognizer.is_ready(self.kroko_stream):
            recognizer.decode_streams([self.kroko_stream])
        print(f"Kroko returned '{recognizer.get_result(self.kroko_stream)}'", file = sys.stderr)
        
        # If we're in speaking mode, we might want to send audio back
        #if self.speaking:
        #    # Echo back the audio (for testing)
        #    await self.send_binary(data)


class WebSocketServer:
    """Main WebSocket server class"""
    
    def __init__(self, host: str = '0.0.0.0', port: int = 9010):
        self.host = host
        self.port = port
        self.sessions: Dict[str, WebSocketSession] = {}
    
    async def handle_connection(self, websocket: websockets.asyncio.server.ServerConnection):
        """Handle a new WebSocket connection"""
        logger.info(f"New connection from {websocket.remote_address}")
        
        # Create session from headers
        headers = websocket.request.headers
        session = WebSocketSession(websocket, headers)
        
        # Store session
        self.sessions[session.session_id] = session
        
        try:
            async for message in websocket:
                if isinstance(message, str):
                    # Text message (JSON)
                    try:
                        data = json.loads(message)
                        logger.debug(f"Received JSON message: {data}")
                        
                        # Route message based on type
                        message_type = data.get('type', '')
                        
                        if message_type == 'hello':
                            await session.handle_hello(data)
                        elif message_type == 'listen':
                            await session.handle_listen(data)
                        elif message_type == 'abort':
                            await session.handle_abort(data)
                        elif message_type == 'mcp':
                            await session.handle_mcp(data)
                        else:
                            logger.warning(f"Unknown message type: {message_type}")
                            
                    except json.JSONDecodeError as e:
                        logger.error(f"Invalid JSON: {e}")
                    except Exception as e:
                        logger.error(f"Error processing message: {e}")
                        
                elif isinstance(message, bytes):
                    # Binary message (audio data)
                    await session.handle_binary_data(message)
                    
        except websockets.exceptions.ConnectionClosed:
            logger.info(f"Session {session.session_id}: Connection closed")
        except Exception as e:
            logger.error(f"Session {session.session_id}: Error in connection: {e}")
        finally:
            # Clean up session
            if session.session_id in self.sessions:
                del self.sessions[session.session_id]
            logger.info(f"Session {session.session_id}: Removed from active sessions")
    
    async def start(self):
        """Start the WebSocket server"""
        logger.info(f"Starting WebSocket server on {self.host}:{self.port}")
        
        # Create WebSocket server
        async with serve(
            self.handle_connection,
            self.host,
            self.port,
            ping_interval=30,
            ping_timeout=60
        ):
            logger.info(f"WebSocket server running on ws://{self.host}:{self.port}/xiaozhi/v1/")
            await asyncio.Future()  # Run forever


if __name__ == '__main__':
    # Create and start the server
    server = WebSocketServer()
    
    try:
        asyncio.run(server.start())
    except KeyboardInterrupt:
        logger.info("Server shutting down...")
    except Exception as e:
        logger.error(f"Server error: {e}")
