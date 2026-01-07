import asyncio
import websockets
import json
import psutil
import time

QUEEN_URL = "ws://192.168.50.115:8080"
RETRY_DELAY = 10
HEARTBEAT_INTERVAL = 5

class Bee:
    def __init__(self):
        self.bee_id = None
        self.status = "idle"

    async def get_system_stats(self):
        """Native stats collection using psutil"""
        # Memory in GB
        mem = psutil.virtual_memory()
        ram_free_gb = mem.available / (1024 ** 3)
        
        # CPU Percentage
        cpu_usage = psutil.cpu_percent(interval=None) # Non-blocking

        return {
            "ram_free_gb": ram_free_gb,
            "cpu_usage_percent": cpu_usage
        }

    async def connect_to_hive(self):
        while True:
            try:
                print(f"🔄 Attempting to connect to Queen at {QUEEN_URL}...")
                async with websockets.connect(QUEEN_URL, max_size=5000000) as websocket:
                    print(f"✅ Connected to Hive at 192.168.50.115")

                    # 0. Break Deadlock: Announce Presence
                    await websocket.send(json.dumps({"type": "BEE_JOIN"}))

                    # 1. Wait for Welcome Message to get ID
                    welcome_msg = await websocket.recv()
                    data = json.loads(welcome_msg)
                    if data.get('type') == 'WELCOME':
                        self.bee_id = data['bee_id']
                        print(f"🆔 Assigned Bee ID: {self.bee_id}")

                    # 2. Listener Task (run in background)
                    async def listener():
                        try:
                            # ... listener code ...
                            pass # Placeholder to match indentation if not modifying listener content directly here
                        except Exception: pass

                    # (Actually we need to be careful with indentation and context. Let's replace the block carefully)
                    # RE-WRITING THE CONNECT METHOD LOGIC PARTIALLY TO INSERT THE SEND
                    
                    # ... [listener definition skipped for brevity in replacement, focusing on TARGET] ... 
                    
                    # Let's target the exact lines for Heartbeat and Connect start separately if possible?
                    # The tool only allows contiguous replacement. 
                    # The user wants "Immediately after connecting...".
                    
                    # I will split this into two replacements if needed or one large one.
                    # Connect change is around line 34.
                    # Heartbeat change is around line 85.
                    # They are far apart. I should use MULTI_REPLACE or two calls. 
                    # I will use replace_file_content for the whole file logic or separate calls.
                    # Let's do separate calls for cleaner diffs. This is call 1/2.


                    # 2. Listener Task (run in background)
                    async def listener():
                        try:
                            async for message in websocket:
                                msg_data = json.loads(message)
                                
                                if msg_data.get('type') == 'TASK_SHARD':
                                    job_id = msg_data.get('jobId')
                                    shard_id = msg_data.get('shardId')
                                    payload = msg_data.get('payload') # List of int
                                    
                                    print(f"\n🐝 Received TASK_SHARD {shard_id} for Job {job_id[:8]}! numbers: {len(payload)}")
                                    
                                    # COMPUTE PHASE (Actual Math)
                                    start_time = time.time()
                                    result = [x**2 for x in payload]
                                    compute_time = time.time() - start_time
                                    
                                    print(f"⚡ Computation complete in {compute_time:.4f}s. Sending results...")
                                    
                                    # Return Result
                                    response = {
                                        "type": "TASK_RESULT",
                                        "jobId": job_id,
                                        "shardId": shard_id,
                                        "result": result
                                    }
                                    await websocket.send(json.dumps(response))

                        except Exception as e:
                            print(f"Listener Error: {e}")

                    asyncio.create_task(listener())

                    # 3. Start Heartbeat Loop
                    while True:
                        stats = await self.get_system_stats()
                        
                        payload = {
                            "type": "HEARTBEAT",
                            "bee_id": self.bee_id,
                            "status": self.status,
                            "ram_free_gb": stats['ram_free_gb'],
                            "cpu_usage_percent": stats['cpu_usage_percent']
                        }
                        
                        print(f"💓 Sending Heartbeat... (RAM: {stats['ram_free_gb']:.2f}GB)")
                        await websocket.send(json.dumps(payload))
                        # print(f"💓 Heartbeat sent: CPU {stats['cpu_usage_percent']}%")
                        
                        await asyncio.sleep(HEARTBEAT_INTERVAL)

            except (websockets.exceptions.ConnectionClosed, ConnectionRefusedError) as e:
                print(f"❌ Connection Lost/Refused: {e}")
                print(f"💤 Retrying in {RETRY_DELAY} seconds...")
                await asyncio.sleep(RETRY_DELAY)
            except Exception as e:
                 print(f"⚠️ Unexpected Error: {e}")
                 await asyncio.sleep(RETRY_DELAY)

if __name__ == "__main__":
    bee = Bee()
    try:
        asyncio.run(bee.connect_to_hive())
    except KeyboardInterrupt:
        print("\n👋 Bee shutting down manually.")
