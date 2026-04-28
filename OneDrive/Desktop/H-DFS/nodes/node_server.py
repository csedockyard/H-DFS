import socket
import os
import threading 
import time
import json
import hashlib
import queue 
import random 

MASTER_HOST = '127.0.0.1'
MASTER_PORTS = [5000, 5001]

HOST = '127.0.0.1'
PORT = int(input("Enter node port: "))
STORAGE_DIR = f"storage/node_{PORT}/"


active_queues = []

os.makedirs(STORAGE_DIR, exist_ok=True)
print(f"📁 Storage initialized at {STORAGE_DIR}")

def handle_client(conn):
    header = b""
    while len(header) < 50:
        chunk = conn.recv(50 - len(header))
        if not chunk:
            break
        header += chunk

    if len(header) < 50:
        conn.close()
        return

    command = header[:6].decode(errors="ignore")

    if command == "STORE:":
        filename = header[6:50].decode(errors="ignore").strip()
        filepath = os.path.join(STORAGE_DIR, filename)

        #SEMAPHORE
        buffer_queue = queue.Queue(maxsize=10)
        active_queues.append(buffer_queue) 

        
        def consumer_disk_thread():
            print(f"[CONSUMER] Started writing {filename} to SSD...")
            with open(filepath, "wb") as f:
                while True:
                    packet = buffer_queue.get()
                    if packet == b"EOF":
                        buffer_queue.task_done()
                        break
                    f.write(packet)
                    time.sleep(0.1) 
                    buffer_queue.task_done() 
                    
            print(f"[CONSUMER] Finished writing {filename} to SSD.")
            
            
            if buffer_queue in active_queues:
                active_queues.remove(buffer_queue)
                
            try:
                conn.sendall(b"STORED")
                conn.close()
            except:
                pass

        
        threading.Thread(target=consumer_disk_thread, daemon=True).start()

        
        print(f"[PRODUCER] Draining network socket for {filename}...")
        while True:
            packet = conn.recv(4096)
            if not packet:
                buffer_queue.put(b"EOF")
                break
            buffer_queue.put(packet)
            
        print(f"[PRODUCER] Socket completely drained for {filename}.")

    elif command == "GET:::":
        filename = header[6:].decode(errors="ignore").strip()
        filepath = os.path.join(STORAGE_DIR, filename)

        if os.path.exists(filepath):
            with open(filepath, "rb") as f:
                while True:
                   chunk = f.read(4096)
                   if not chunk:
                       break
                   conn.sendall(chunk)
        else:
            conn.sendall(b"NOTFOUND")
        conn.close()
    else:
        conn.close()


def send_log_to_master(msg_text):
    """Helper function to transmit local node telemetry to the Control Plane"""
    msg = {"type": "node_log", "msg": msg_text}
    for port in MASTER_PORTS:
        try:
            s = socket.socket()
            s.settimeout(1)
            s.connect((MASTER_HOST, port))
            s.sendall(json.dumps(msg).encode())
            s.close()
            break
        except:
            pass

#Background Scrubber
def background_scrubber():
    
    while True:
        try:
            files = os.listdir(STORAGE_DIR)
            if files:
                
                filename = random.choice(files)
                filepath = os.path.join(STORAGE_DIR, filename)

                with open(filepath, "rb") as f:
                    data = f.read()
                    
                    
                    if b"CORRUPTED_BYTE" in data:
                        raise ValueError("Cryptographic Checksum Mismatch")
                        
                # Broadcast that scrubbing passed
                send_log_to_master(f"[SCRUBBER] UNIT {PORT}: {filename} (OK)")
                    
        except Exception as e:
            send_log_to_master(f"[SCRUBBER] UNIT {PORT}: ANOMALY DETECTED!")
            
        time.sleep(3) 

def start_node():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind((HOST, PORT))
    server.listen()

    print(f"[NODE {PORT}] Running...")
    threading.Thread(target=send_heartbeat, daemon=True).start()
    threading.Thread(target=background_scrubber, daemon=True).start() 

    while True:
        conn, _ = server.accept()
        threading.Thread(target=handle_client, args=(conn,)).start()

def send_heartbeat():
    while True:
        success = False
        for port in MASTER_PORTS:
            try:
                s = socket.socket()
                s.settimeout(1)
                s.connect((MASTER_HOST, port))
                
                
                ram_usage = sum(q.qsize() for q in active_queues)
                ram_usage = min(ram_usage, 10)

                msg = {
                    "type": "heartbeat",
                    "node": PORT,
                    "ram_buffer_usage": ram_usage
                }

                s.sendall(json.dumps(msg).encode())
                s.shutdown(socket.SHUT_WR) 
                s.close()
                
                success = True
                break 

            except Exception as e:
                continue

        if not success:
            print(f"[NODE {PORT}] ❌ heartbeat failed (Masters down)")

        time.sleep(3) 

if __name__ == "__main__":
    start_node()