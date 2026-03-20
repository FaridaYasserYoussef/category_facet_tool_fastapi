# # websocket_manager.py
# import asyncio
# from fastapi import WebSocket, WebSocketDisconnect
# import traceback as tb

# import logging
# logger = logging.getLogger(__name__)


# class ClientInfo:
#     def __init__(self):
#         self.snapshot_in_progress = True
#         self.queue = asyncio.Queue()
#         self.latest_state = {}
#         self.latest_state_general = {}
#         self.lock = asyncio.Lock()  # per-client lock
#         self.last_ping = asyncio.get_running_loop().time()
#         self.connection_active = True
#         # self.id = unique_id


# class WebSocketManager:
#     _instance = None
#     def __init__(self):
#         self.clients = set()
#         self.client_info = {}
#         self.clients_lock = asyncio.Lock()
#         self.general_state = {}

    
#     def __new__(cls, *args, **kwargs):
#         if cls._instance is None:
#             cls._instance = super().__new__(cls)
#         return cls._instance
    
#     async def heartbeat_monitor(self, ws: WebSocket):
#         """Send periodic pings and detect disconnection"""
#         info = self.client_info.get(ws)
#         if not info:
#             return
            
#         try:
#             while True:
#                 await asyncio.sleep(15)  # Ping every 15 seconds
                
#                 # Check if last pong was too long ago
#                 time_since_pong = asyncio.get_running_loop().time() - info.last_ping
#                 if time_since_pong > 60:  # No pong in 60 seconds
#                     logger.info(f"Client timeout - no pong in {time_since_pong}s")
#                     info.connection_active = False
#                     await ws.close(code=1000, reason="Heartbeat timeout")
#                     break
                
#                 try:
#                     await ws.send_json({"type": "ping"})
#                 except Exception as e:
#                     logger.error(f"Heartbeat send failed: {e}")
#                     info.connection_active = False
#                     break
                    
#         except asyncio.CancelledError:
#             pass
    

#     async def send_snapshot(self, ws: WebSocket):
#         """Send initial snapshot with improved error handling"""
        
#         info: ClientInfo = self.client_info.get(ws)
#         if not info:
#             logger.info("⚠️ No client info found for snapshot")
#             return
        
#         try:
#             # Small delay to ensure connection is stable
#             await asyncio.sleep(0.5)
            
#             logger.info("general_state before sending the snapshot " + str(self.general_state))
#             state_general = self.general_state
            
#             # Send snapshot even if empty (so frontend knows connection is ready)
#             general_snapshot_data = [state_general] if state_general else []
#             await ws.send_json({"type": "snapshot", "data": general_snapshot_data})
#             logger.info(f"📸 General Snapshot sent: {general_snapshot_data}")
#             # Atomically mark snapshot complete and drain queue
#             async with info.lock:
#                 info.snapshot_in_progress = False
#                 latest_update_general = [info.latest_state_general] if info.latest_state_general else []
#                 if latest_update_general:
#                     await ws.send_json({"type": "update", "data":latest_update_general})                    
#         except Exception as e:
#             logger.error(f"❌ Error sending snapshot: {e}")
#             tb.print_exc()

#     async def connect(self, ws: WebSocket):
#         await ws.accept()
#         logger.info(f"✅ New client connected: {ws.client}")
#         self.client_info[ws] = ClientInfo()
#         async with self.clients_lock:
#             self.clients.add(ws)
#         # Start snapshot in background
#         print("self.clients is",self.clients)
#         snapshot_task = asyncio.create_task(self.send_snapshot(ws))
        
#         # Start heartbeat
#         heartbeat_task = asyncio.create_task(self.heartbeat_monitor(ws))
        
#         try:
#             while True:
#                 try:
#                     # Set a timeout for receiving messages
#                     message = await asyncio.wait_for(ws.receive_text(), timeout=30.0)
                    
#                     if message == "pong":
#                         info = self.client_info.get(ws)
#                         if info:
#                             info.last_ping = asyncio.get_running_loop().time()
#                         continue
                        
#                     logger.info(f"📨 Received from client: {message}")
                    
#                 except asyncio.TimeoutError:
#                     # No message received in 30 seconds, but that's okay
#                     # Heartbeat will handle disconnection detection
#                     continue
                    
#         except WebSocketDisconnect:
#             logger.info("👋 Client disconnected normally")
#         except Exception as e:
#             logger.error(f"❌ WebSocket error: {e}")
#             tb.print_exc()
#         finally:
#             # Cleanup
#             snapshot_task.cancel()
#             heartbeat_task.cancel()
            
#             async with self.clients_lock:
#                 self.clients.discard(ws)
#             self.client_info.pop(ws, None)
            
#             try:
#                 await ws.close()
#             except:
#                 pass
            
#             logger.info("🧹 Client cleanup complete")
        

    
#     async def broadcast_general_update(self, update: dict):
#         """Broadcast update with improved error handling and logging"""
        
#         # Update global state
#         # self.general_state = update
        
#         logger.info(f"📢 Broadcasting update to {len(self.clients)} clients: {update}")
        
#         async with self.clients_lock:
#             current_clients = list(self.clients)
            

#         if not current_clients:
#             logger.info("⚠️ No clients connected to broadcast to")
#             return

#         failed_clients = []
#         success_count = 0
        
#         for ws in current_clients:
#             info = self.client_info.get(ws)
#             if not info or not info.connection_active:
#                 logger.info(f"⚠️ Client not active, skipping")
#                 failed_clients.append(ws)
#                 continue

#             try:
#                 async with info.lock:
#                     if info.snapshot_in_progress:
#                         logger.info(f"⏳ Snapshot in progress, queuing update")
#                         info.latest_state_general = self.general_state
#                     else:
#                         # Send immediately with timeout
#                         await asyncio.wait_for(
#                             ws.send_json({"type": "update", "data": [update]}),
#                             timeout=5.0
#                         )
#                         logger.info(f"✅ Sent update to client")
#                         success_count += 1
                        
#             except asyncio.TimeoutError:
#                 logger.info(f"⏱️ Timeout sending to client, marking for removal")
#                 failed_clients.append(ws)
#                 info.connection_active = False
                
#             except Exception as e:
#                 logger.error(f"❌ Error broadcasting to client: {e}")
#                 failed_clients.append(ws)

#         logger.info(f"✅ Successfully sent to {success_count}/{len(current_clients)} clients")

#         # Clean up failed clients
#         if failed_clients:
#             async with self.clients_lock:
#                 for ws in failed_clients:
#                     self.clients.discard(ws)
#                     self.client_info.pop(ws, None)
#                     try:
#                         await ws.close()
#                     except:
#                         pass







import asyncio
import logging
import traceback as tb
from fastapi import WebSocket, WebSocketDisconnect

logger = logging.getLogger(__name__)


class ClientInfo:
    def __init__(self):
        self.snapshot_in_progress = True
        self.queue = asyncio.Queue()
        self.latest_state_general = None
        self.lock = asyncio.Lock()
        self.last_ping = asyncio.get_running_loop().time()
        self.connection_active = True


class WebSocketManager:
    _instance = None

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        if not hasattr(self, "initialized"):
            self.clients = set()
            self.client_info = {}
            self.clients_lock = asyncio.Lock()
            self.general_state = {}
            self.initialized = True

    # ----------------------------
    # Heartbeat
    # ----------------------------
    async def heartbeat_monitor(self, ws: WebSocket):
        info = self.client_info.get(ws)
        if not info:
            return

        try:
            while True:
                await asyncio.sleep(15)

                time_since_pong = (
                    asyncio.get_running_loop().time() - info.last_ping
                )

                if time_since_pong > 60:
                    info.connection_active = False
                    await ws.close(code=1000, reason="Heartbeat timeout")
                    break

                try:
                    await asyncio.wait_for(
                        ws.send_json({"type": "ping"}),
                        timeout=5,
                    )
                except Exception:
                    info.connection_active = False
                    break

        except asyncio.CancelledError:
            pass

    # ----------------------------
    # Snapshot
    # ----------------------------
    async def send_snapshot(self, ws: WebSocket):
        info = self.client_info.get(ws)
        if not info:
            return

        try:
            state_general = self.general_state

            general_snapshot_data = (
                [state_general] if state_general else []
            )

            await asyncio.wait_for(
                ws.send_json(
                    {"type": "snapshot", "data": general_snapshot_data}
                ),
                timeout=10,
            )

            async with info.lock:
                info.snapshot_in_progress = False

                if info.latest_state_general:
                    await ws.send_json(
                        {
                            "type": "update",
                            "data": [info.latest_state_general],
                        }
                    )

        except Exception as e:
            logger.error(f"Snapshot error: {e}")
            tb.print_exc()

    # ----------------------------
    # Connection Handler
    # ----------------------------
    async def connect(self, ws: WebSocket):
        await ws.accept()

        self.client_info[ws] = ClientInfo()

        async with self.clients_lock:
            self.clients.add(ws)

        snapshot_task = asyncio.create_task(
            self.send_snapshot(ws)
        )

        heartbeat_task = asyncio.create_task(
            self.heartbeat_monitor(ws)
        )

        try:
            while True:
                try:
                    message = await asyncio.wait_for(
                        ws.receive_text(),
                        timeout=30.0,
                    )

                    if message == "pong":
                        info = self.client_info.get(ws)
                        if info:
                            info.last_ping = (
                                asyncio.get_running_loop().time()
                            )
                        continue

                except asyncio.TimeoutError:
                    continue

        except WebSocketDisconnect:
            pass
        except Exception as e:
            logger.error(f"WebSocket error: {e}")
            tb.print_exc()
        finally:
            snapshot_task.cancel()
            heartbeat_task.cancel()

            async with self.clients_lock:
                self.clients.discard(ws)

            self.client_info.pop(ws, None)

            try:
                await ws.close()
            except Exception:
                pass

    # ----------------------------
    # Broadcast
    # ----------------------------
    async def broadcast_general_update(self, update: dict):

        async with self.clients_lock:
            clients = list(self.clients)

        if not clients:
            return

        for ws in clients:
            info = self.client_info.get(ws)
            if not info or not info.connection_active:
                continue

            try:
                async with info.lock:
                    if info.snapshot_in_progress:
                        info.latest_state_general = update
                    else:
                        await asyncio.wait_for(
                            ws.send_json(
                                {"type": "update", "data": [update]}
                            ),
                            timeout=5,
                        )

            except Exception:
                info.connection_active = False