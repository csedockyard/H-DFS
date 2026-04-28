import os
import random

def sabotage_cluster():
    print("========================================")
    print(" ☢️  INITIATING CHAOS MONKEY  ☢️ ")
    print("========================================")
    
    if not os.path.exists('storage'):
        print("[ERROR] Storage directory not found.")
        return
        
    storage_dirs = [d for d in os.listdir('storage') if os.path.isdir(os.path.join('storage', d))]
    if not storage_dirs:
        print("[ERROR] No active hardware nodes found.")
        return
    
    # 1. Pick a random node to completely sabotage
    target_node = random.choice(storage_dirs)
    node_path = os.path.join('storage', target_node)
    
    chunks = os.listdir(node_path)
    if not chunks:
        print(f"[WARN] {target_node} is completely empty. No data to corrupt.")
        return
        
    # 2. Corrupt EVERY chunk on this node to guarantee an instant Scrubber hit
    try:
        for chunk in chunks:
            chunk_path = os.path.join(node_path, chunk)
            # 'ab' mode appends binary data, bypassing strict text locks
            with open(chunk_path, "ab") as f:
                f.write(b"CORRUPTED_BYTE")
            
        print(f"[SUCCESS] 💥 MASS SABOTAGE EXECUTED ON {target_node.upper()}!")
        print(f"[SYSTEM]  {len(chunks)} shards physically corrupted.")
        print("-> Switch back to your Dashboard. The Scrubber will catch it almost instantly!")
    except Exception as e:
        print(f"[ERROR] Sabotage failed due to strict OS lock: {e}")

if __name__ == "__main__":
    sabotage_cluster()