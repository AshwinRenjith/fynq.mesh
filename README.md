
# fynq.Mesh: The Global Digital Hive

## Phase 1: The Nervous System

fynq.Mesh is a decentralized computing network that pools idle RAM and GPU power. This phase establishes the core networking layer between the Central Orchestrator (**The Queen**) and the Worker Nodes (**The Bees**).

### 🚀 Quick Start

#### 1. Start the Queen (Server)
The Queen manages the hive, assigns IDs, and monitors node health.
```bash
cd server
npm install
node index.js
```
*Expected Output:* `👑 Queen Hive listening on port 8080`

#### 2. Start a Bee (Worker)
The Bee is a mesmerizingly resilient worker that connects to the Queen and offers its resources.
```bash
cd worker
pip install -r requirements.txt
python bee.py
```
*Expected Output:* `✅ Connected to Hive! 🆔 Assigned Bee ID: ...`

#### 3. The Command Center (Manual)
Open your browser and navigate to:
`http://localhost:8080`

---

### 🧠 Educational: The Heartbeat Protocol

For your networking exams, understanding how we maintain the "Liveness" of the grid is crucial. We use a **Heartbeat Protocol**.

#### Why do we need it?
In a distributed system, nodes (laptops) can disappear instantly (lid close, wifi loss) without sending a "Goodbye" message (TCP RST). The Server would think they are still online.

#### The Logic
1.  **Connection:** When a Bee connects via WebSocket, the Queen assigns a unique UUID (`bee_id`).
2.  **The Pulse:** Every **5 seconds**, the Bee sends a specific JSON packet:
    ```json
    {
      "type": "HEARTBEAT",
      "bee_id": "...",
        "status": "idle",
      "ram_free_gb": 4.2,
      "cpu_usage_percent": 12.5
    }
    ```
3.  **Monitor:** The Queen listens. If the Queen receives this, she logs the stats.
4.  **Failure Detection (Future):** In the next phase, if the Queen *doesn't* receive a heartbeat for >15 seconds, she will mark the node as `DEAD` and re-assign its work.

### 🛡️ Resilience: The Retry Loop

If the Server (Queen) crashes or restarts, the clients (Bees) must not crash. We implemented a **Linear Backoff** retry mechanism.

**Code Insight (`worker/bee.py`):**
```python
while True:
    try:
        connect()
    except ConnectionRefused:
        print("Queen offline, Retrying in 10s...")
        sleep(10)
```
This ensures the Grid automatically self-heals as soon as the Server comes back online.

---

### 🧮 Educational: MapReduce & Time Complexity (DAA)

In Mission 3, we implemented the **MapReduce** architecture to process 1,000,000 numbers.

#### The Algorithm
1.  **Map (Sharding)**: The Queen splits the Array $A$ of size $N$ into $k$ chunks (where $k$ is the number of Bees).
2.  **Compute**: Each Bee processes its chunk in parallel.
3.  **Reduce**: The Queen waits for all $k$ results and combines them.

#### Time Complexity Analysis
*   **Sequential Time (Single PC):** $O(N)$
    *   One CPU must do 1,000,000 operations.
*   **Distributed Time (Our Hive):** $O(N/k) + T_{network}$
    *   If we have 4 Bees ($k=4$), each Bee only does 250,000 operations.
    *   Ideally, this is **4x faster**.
    *   *Real World Note:* The term $T_{network}$ (latency to send/receive data) prevents perfect linear scaling. If the task is too small, $T_{network} > O(N/k)$, making distributed computing slower. This is why we use large datasets (1M+ items).

---

### 🏛️ The Truth Protocol (Zero-Trust Security)

In Phase 4, we implemented **Redundant Verification** and **Privacy Obfuscation**. We assume **Zero Trust**: any worker could be malicious.

#### 1. 2-out-of-3 Consensus
Instead of trusting one Bee, we send the *same* shard to **Two Different Bees**.
*   Bee A returns Result $R_A$.
*   Bee B returns Result $R_B$.
*   **The Queen Judges**: If $R_A == R_B$, the result is accepted. If $R_A \neq R_B$, the shard is discarded and sent to a 3rd Bee to break the tie.
*   **Cost**: This doubles the compute cost ($2x$), but guarantees integrity.

#### 2. Homomorphic-Lite Obfuscation
Workers should not see the raw financial data. We use a simple mathematical mask.
*   **Mask**: Queen multiplies input by 10 ($x' = 10x$).
*   **Compute**: Bee calculates $y' = (x')^2 = 100x^2$.
*   **Unmask**: Queen divides result by 100 ($y = y' / 100 = x^2$).
*   **Result**: The worker only saw values that were 10x larger than reality, and never knew the true input.

---

### 🖥️ Efficiency of Aggregation

In the **Command Center**, you will see a metric called **Total Virtual RAM**.
*   This demonstrates the power of the hive.
*   A single student laptop has ~4GB Free RAM (useless for running Llama 3).
*   **10 Student Laptops = 40GB Pooled RAM**.
*   This aggregate memory allows us to shard AI models that would *never* fit on a single consumer device.
