import asyncio
import json
import websockets

connected_peers = {}

async def notify_peers_update():
    """Broadcasts the current list of online peers to everyone."""
    if connected_peers:
        peer_list = []
        for peer_id, data in connected_peers.items():
            peer_list.append({
                "id": peer_id,
                "ip": data["ip"],
                "name": data["name"],
                "file_port": data["file_port"],
                "screen_port": data["screen_port"]
            })
        
        message = json.dumps({"type": "peer_list", "peers": peer_list})
        await asyncio.gather(*(p["ws"].send(message) for p in connected_peers.values()))

async def handle_client(websocket):
    peer_id = None
    # Automatically get the IP address the connection is coming from
    client_ip = websocket.remote_address[0]
    
    try:
        async for message in websocket:
            data = json.loads(message)
            action = data.get("type")

            if action == "register":
                peer_id = data.get("peer_id")
                if peer_id:
                    connected_peers[peer_id] = {
                        "ws": websocket,
                        "ip": data.get("local_ip", client_ip), # Use reported local IP, fallback to socket IP
                        "name": data.get("name", "Unknown"),
                        "file_port": data.get("file_port", 0),
                        "screen_port": data.get("screen_port", 49155)
                    }
                    print(f"[+] {peer_id} connected from {client_ip}.")
                    await notify_peers_update()

            # Forward WebRTC/STUN signaling messages directly to the target
            elif action in ["offer", "answer", "ice_candidate"]:
                target_id = data.get("target_id")
                if target_id and target_id in connected_peers:
                    await connected_peers[target_id]["ws"].send(message)

    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        if peer_id and peer_id in connected_peers:
            del connected_peers[peer_id]
            print(f"[-] {peer_id} disconnected.")
            await notify_peers_update()

async def main():
    import os
    # Use Render's dynamically assigned PORT, fallback to 8765 for local testing
    port = int(os.environ.get("PORT", 8765)) 
    print(f"Starting ShareBridge Signaling Server on ws://0.0.0.0:{port}")
    async with websockets.serve(handle_client, "0.0.0.0", port):
        await asyncio.Future()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[!] Signaling server stopped by user.")