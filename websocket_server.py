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
# Configure logging
logging.basicConfig(
    level=logging.INFO,
    stream=sys.stderr,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
import uuid
import struct
from typing import Dict, Any, Optional, Tuple, List
import websockets
from websockets.asyncio.server import serve

from pocket_tts import TTSModel
import scipy.io.wavfile
import io
import numpy as np
from pyogg import OpusEncoder

import kroko_onnx

import aiohttp
from mcp import ClientSession
from mcp.client.sse import sse_client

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
#audio = tts_model.generate_audio(voice_state, "Hello world, this is a test.")
## Audio is a 1D torch tensor containing PCM data.
#scipy.io.wavfile.write("output.wav", tts_model.sample_rate, audio.numpy())

logger = logging.getLogger(__name__)

def format_tools_for_llm(mcp_tools: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Convert MCP tool format to LLM-compatible tool format"""
    llm_tools = []
    for tool in mcp_tools:
        llm_tool = {
            "type": "function",
            "function": {
                "name": tool.get("name", ""),     
                "description": tool.get("description", ""),
                "parameters": tool.get("parameters", {})
            }
        }
        llm_tools.append(llm_tool)
    return llm_tools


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
            'sample_rate': 24000,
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
        self.opus_encoder = None

        self._sse_context = None
        self._sse_client_context = None
        self._sse_read = None
        self._sse_write = None

    async def __aenter__(self):
        await self._ensure_sse_client()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self._sse_context is not None:
            await self._sse_context.__aexit__(exc_type, exc_val, exc_tb)
        if self._sse_client_context is not None:
            await self._sse_client_context.__aexit__(exc_type, exc_val, exc_tb)

    async def _ensure_sse_client(self):
        print("Ensuring sse_client 0")
        if self._sse_context is None:
            print("Ensuring sse_client")
            self._sse_context = sse_client('http://localhost:8000/sse')
            print("Ensuring sse_client A")
            self._sse_read, self._sse_write = await self._sse_context.__aenter__()
            print("Ensuring sse_client B")
            self._sse_client_context = ClientSession(self._sse_read, self._sse_write)
            print("Ensuring sse_client C")
            self._sse_client = await self._sse_client_context.__aenter__()
            print("Ensuring sse_client D")
            await self._sse_client.initialize()
            print("Ensuring sse_client E")
            tools_result = await self._sse_client.list_tools()
            self.tools = [
                    {
                        "name": tool.name,
                        "description": tool.description,
                        "parameters": tool.inputSchema
                    }
                    for tool in tools_result.tools
                ]
            print("Ensuring sse_client F")
            for tool in self.tools:
                logger.info(f"  - {tool.get('name', 'unknown')}: {tool.get('description', 'No description')}")

    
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
        
        # Request list of callable MCP functions from device
        await self.request_tools_list()
        await self.call_device_tool("self.get_device_status", {})
        await self.call_device_tool("self.screen.set_brightness", {'brightness':10})
        await self.call_device_tool("self.audio_speaker.set_volume", {'volume':30})
        await self.call_device_tool("self.screen.set_theme", {'theme':'dark'})
        
        return True
    
    async def request_tools_list(self):
        """Request the list of callable MCP functions from the device"""
        message = {
            'session_id': self.session_id,
            'type': 'mcp',
            'payload': {
                'jsonrpc': '2.0',
                'method': 'tools/list',
                'id': 1
            }
        }
        await self.send_message(message)
        logger.info(f"Session {self.session_id}: Requested tools/list from device")

    async def call_device_tool(self, name, args):
        message = {
            'session_id': self.session_id,
            'type': 'mcp',
            'payload': {
                'jsonrpc': '2.0',
                'method': 'tools/call',
                'id': 1,
                'params': {
                    'name': name,
                    'arguments': args
                }
            }
        }
        await self.send_message(message)
        logger.info(f"Session {self.session_id}: Requested tools/list from device")
    
    async def handle_listen(self, message: Dict[str, Any]):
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
        reason = message.get('reason', 'unknown')
        logger.info(f"Session {self.session_id}: Abort requested - {reason}")
        tts_stop_msg = {
            'session_id': self.session_id,
            'type': 'tts',
            'state': 'stop'
        }
        await self.send_message(tts_stop_msg)
        
        # Stop any ongoing operations
        self.listening = False
        self.speaking = False
        
        await self.websocket.close()
        
        return True
    
    async def handle_mcp(self, message: Dict[str, Any]):
        logger.info(f"Session {self.session_id}: MCP message received: {json.dumps(message)}")
        
    async def llm_request(self, payload):
        async with aiohttp.ClientSession() as session:
            async with session.post("http://127.0.0.1:8080/v1/chat/completions", json = payload) as response:
                response.raise_for_status()
                return await response.json()

    async def handle_request(self, request):
        self.speaking = True
        tts_start_msg = {
            'session_id': self.session_id,
            'type': 'tts',
            'state': 'start'
        }
        await self.send_message(tts_start_msg)

        messages = [
                { "role": "system", "content": "User will speak in French. Always answer in English. Keep the answer very short, 10 words max." },
                { "role": "user", "content": request },
        ]

        tools = format_tools_for_llm(self.tools)
        max_iterations = 10
        iteration = 0
        while iteration < max_iterations:
            response = await self.llm_request({
                "messages": messages,
                "tools": tools
            })
            logger.info(f"LLM response {json.dumps(response, indent=2)}")
            response = response['choices'][0]['message']
            if "tool_calls" not in response:
                logger.info("No more tool call, done.")
                break
            tool_calls = response["tool_calls"]
            for tool_call in tool_calls:
                tool_name = tool_call['function']['name']
                arguments = json.loads(tool_call['function']['arguments'])
                logger.info(f"Calling {tool_name}")
                logger.info(f"  Arguments {json.dumps(arguments)}")
                result = await self._sse_client.call_tool(tool_name, arguments)
                result = {"content": [result.model_dump() for content in result.content]}
                logger.info(f"  => Result: {json.dumps(result)}")
                messages.append({
                    "role": "assistant",
                    "content": response["content"],
                    })
                messages.append({
                    "role": "tool", "tool_call_id": f"call_{iteration}",
                    "name": tool_name,
                    "content": json.dumps(result)
                })


        text = response['content']
        audio = tts_model.generate_audio(voice_state, text)
        sample_rate = tts_model.sample_rate

        if self.opus_encoder is None:
            self.opus_encoder = OpusEncoder()
            self.opus_encoder.set_application("voip")
            self.opus_encoder.set_channels(1)
            self.opus_encoder.set_sampling_frequency(sample_rate)

        audio_np = audio.numpy()
        num_samples = len(audio_np)
        frame_duration_ms = self.audio_params['frame_duration']
        frame_size = int(sample_rate * frame_duration_ms / 1000)

        initial_ahead = 60
        for i in range(0, num_samples, frame_size):
            chunk = audio_np[i:i + frame_size]
            if len(chunk) < frame_size:
                chunk = np.pad(chunk, (0, frame_size - len(chunk)))
            chunk *= (32*1024 - 1)
            chunk = chunk.astype(np.int16)
            opus_data = self.opus_encoder.encode(chunk.tobytes())
            await self.send_binary(opus_data)
            await asyncio.sleep((frame_duration_ms - initial_ahead) / 1000.0)
            initial_ahead = 0

        tts_stop_msg = {
            'session_id': self.session_id,
            'type': 'tts',
            'state': 'stop'
        }
        await self.send_message(tts_stop_msg)

        self.speaking = False

        self.kroko_stream = recognizer.create_stream()

        await self.websocket.close()

    
    async def handle_binary_data(self, data: bytes):
        """Handle binary data (audio) from device"""
        # In a real implementation, you would process the Opus audio data
        # For now, just log it
        logger.debug(f"Session {self.session_id}: Received {len(data)} bytes of audio data")
        
        f = self.file_output
        res = self.opus_decoder.decode(bytearray(data))
        f.write(res)
        res = res.cast('h')
        res = list(res)
        res = [x / (32*1024) for x in res]
        
        self.kroko_stream.accept_waveform(self.audio_params['sample_rate'], res)
        while recognizer.is_ready(self.kroko_stream):
            recognizer.decode_streams([self.kroko_stream])
        stt_result = recognizer.get_result(self.kroko_stream)
        logger.debug(f"Kroko returned '{stt_result}'")
        
        if not self.speaking and ('.' in stt_result or '?' in stt_result):
            print("Got a request", stt_result, file=sys.stderr)
            await self.handle_request(stt_result)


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
        async with WebSocketSession(websocket, headers) as session:
            # Store session
            self.sessions[session.session_id] = session
            
            try:
                async for message in websocket:
                    if isinstance(message, str):
                        # Text message (JSON)
                        try:
                            data = json.loads(message)
                            logger.info(f"Received JSON message: {json.dumps(data)}")
                            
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
            except:
                logger.exception(f"Session {session.session_id}: Error in connection")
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
