
const WebSocket = require('ws');
const http = require('http');
const { v4: uuidv4 } = require('uuid');
const fs = require('fs');
const path = require('path');

const PORT = 8080;

// Store active jobs: Map<JobId, { startTime, totalChunks, results: [], receivedChunks: 0 }>
const jobs = new Map();
// Store active UI clients
const uiClients = new Set();
// Store active bees: Map<BeeID, { ws, stats, lastSeen, id }>
const bees = new Map();

// 1. Create HTTP Server (for the Trigger & UI)
const server = http.createServer((req, res) => {
    res.setHeader('Access-Control-Allow-Origin', '*');

    if (req.method === 'GET' && req.url === '/') {
        // Serve UI
        fs.readFile(path.join(__dirname, 'public', 'index.html'), (err, data) => {
            if (err) {
                res.writeHead(500);
                res.end('Error loading UI');
            } else {
                res.writeHead(200, { 'Content-Type': 'text/html' });
                res.end(data);
            }
        });
    }
    else if (req.method === 'GET' && req.url === '/assign') {
        const activeBees = Array.from(bees.values()).filter(b => b.ws.readyState === WebSocket.OPEN && b.stats);

        if (activeBees.length > 1) { // Need >1 for Consensus (2+)
            const numBees = activeBees.length;
            const jobId = uuidv4();
            const totalNumbers = 1000000;

            broadcastLog(`🔥 IGNITION: Starting Job ${jobId.substring(0, 8)} with ${numBees} workers...`);
            console.log(`\nStarting Job ${jobId.substring(0, 8)}...`);

            // Generate Data
            const data = Array.from({ length: totalNumbers }, (_, i) => i + 1);
            const chunkSize = Math.ceil(totalNumbers / numBees);

            // Initialize Job with Shard Tracking
            const shards = new Map();
            const totalChunks = numBees;

            jobs.set(jobId, {
                startTime: Date.now(),
                totalChunks: totalChunks,
                shards: shards,
                completedShards: 0
            });

            // Distribute Chunks
            activeBees.forEach((bee, index) => {
                const start = index * chunkSize;
                const end = Math.min(start + chunkSize, totalNumbers);
                const rawChunk = data.slice(start, end);
                const obfuscatedChunk = rawChunk.map(n => n * 10);

                const primaryBee = activeBees[index];
                const secondaryBee = activeBees[(index + 1) % numBees];

                const shardId = index;
                shards.set(shardId, {
                    pending: new Set([primaryBee.id, secondaryBee.id]),
                    results: [],
                    verified: null
                });

                const taskPayload = {
                    type: 'TASK_SHARD',
                    jobId: jobId,
                    shardId: shardId,
                    payload: obfuscatedChunk
                };

                primaryBee.ws.send(JSON.stringify(taskPayload));
                secondaryBee.ws.send(JSON.stringify(taskPayload));

                broadcastLog(` -> Dispatched Shard ${shardId} to Bees ${primaryBee.id.substring(0, 4)}.. & ${secondaryBee.id.substring(0, 4)}..`);
            });

            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ success: true, message: `Secure Job ${jobId} started.` }));

        } else {
            res.writeHead(503, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ success: false, message: 'Need at least 2 Bees for Consensus!' }));
        }
    } else {
        res.writeHead(404);
        res.end('Not Found');
    }
});

// 2. Attach WebSocket Server
const wss = new WebSocket.Server({ server });

console.log(`👑 Queen Hive (HTTP+WS) listening on port ${PORT}`);

// --- Helper Functions ---

function calculateScore(stats) {
    if (!stats) return 0;
    return (stats.ram_free_gb * 0.7) + ((100 - stats.cpu_usage_percent) * 0.3);
}

function broadcastLog(message) {
    const packet = JSON.stringify({ type: 'HIVE_LOG', message, timestamp: new Date().toLocaleTimeString() });
    uiClients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) client.send(packet);
    });
}

// --- WebSocket Logic ---

wss.on('connection', (ws) => {

    // We need to differentiate Bee from UI.
    // Flow: 
    // 1. Connection opens.
    // 2. Client sends FIRST message.
    // 3. If "UI_JOIN" -> Register as UI.
    // 4. If "HEARTBEAT" (or other bee msg) -> Register as Bee.

    let isUI = false;
    let beeId = null;

    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message);

            if (data.type === 'UI_JOIN') {
                isUI = true;
                uiClients.add(ws);
                console.log('🖥️  UI Client Connected');
                // Send immediate state
                sendStateToClient(ws);
                return;
            }

            if (isUI) return; // UI shouldn't send other messages for now

            // BEE LOGIC
            // Allow explicit BEE_JOIN or fallback to implicit creation on first message
            if (data.type === 'BEE_JOIN' || (!beeId && data.type !== 'UI_JOIN')) {
                if (!beeId) {
                    // First message from a potential Bee
                    beeId = uuidv4();
                    // Initialize with default stats so it's "Active" (Connecting) immediately
                    bees.set(beeId, {
                        ws,
                        stats: { ram_free_gb: 0, cpu_usage_percent: 0, status: 'connecting' },
                        lastSeen: Date.now(),
                        id: beeId
                    });

                    ws.send(JSON.stringify({ type: 'WELCOME', bee_id: beeId }));
                    console.log(`🐝 New Bee Joined! Assigned ID: ${beeId}`);
                    broadcastLog(`🐝 New Bee Joined: ${beeId.substring(0, 8)}`);
                }
            }

            if (data.type === 'HEARTBEAT') {
                const bee = bees.get(beeId);
                if (bee) {
                    bee.stats = {
                        ram_free_gb: data.ram_free_gb,
                        cpu_usage_percent: data.cpu_usage_percent,
                        status: data.status
                    };
                    bee.lastSeen = Date.now();

                    // Debug Log
                    const activeCount = Array.from(bees.values()).filter(b => b.stats).length;
                    console.log(`💓 Received Heartbeat from ${beeId.substring(0, 8)} | Active Count: ${activeCount}`);
                }
            } else if (data.type === 'TASK_RESULT') {
                const job = jobs.get(data.jobId);
                if (job) {
                    let shardIdFound = -1;
                    if (data.shardId !== undefined) {
                        shardIdFound = data.shardId;
                    } else {
                        // Fallback
                        for (const [sId, sData] of job.shards) {
                            if (sData.pending.has(beeId)) {
                                shardIdFound = sId;
                                break;
                            }
                        }
                    }

                    if (shardIdFound !== -1) {
                        const shard = job.shards.get(shardIdFound);
                        shard.pending.delete(beeId);
                        shard.results.push({ beeId, result: data.result });

                        // broadcastLog(` <- Result for Shard ${shardIdFound} from ${beeId.substring(0,4)}..`);

                        if (shard.results.length === 2 && !shard.verified) {
                            const r1 = shard.results[0].result;
                            const r2 = shard.results[1].result;
                            const isMatch = r1.length === r2.length && r1.every((val, i) => val === r2[i]);

                            if (isMatch) {
                                broadcastLog(`✅ Consensus Reached for Shard ${shardIdFound}!`);
                                console.log(`✅ Consensus Reached for Shard ${shardIdFound}!`);
                                const validResult = r1.map(n => n / 100);
                                shard.verified = validResult;
                                job.completedShards++;
                            } else {
                                broadcastLog(`🚨 CONFLICT on Shard ${shardIdFound}!`);
                                console.error(`🚨 CONFLICT on Shard ${shardIdFound}!`);
                            }
                        }

                        if (job.completedShards === job.totalChunks) {
                            const totalTime = Date.now() - job.startTime;
                            broadcastLog(`🎉 Job ${data.jobId.substring(0, 8)} COMPLETE in ${totalTime}ms!`);
                            console.log(`🎉 Job COMPLETE in ${totalTime}ms!`);
                            jobs.delete(data.jobId);
                        }
                    }
                }
            }
        } catch (e) {
            // console.error(e);
        }
    });

    ws.on('close', () => {
        if (isUI) {
            uiClients.delete(ws);
        } else if (beeId) {
            bees.delete(beeId);
            broadcastLog(`🚫 Bee Disconnected: ${beeId.substring(0, 8)}`);
            console.log(`🚫 Bee Disconnected: ${beeId}`);
        }
    });

    ws.on('error', () => { });
});

function sendStateToClient(ws) {
    const activeBeesList = Array.from(bees.values())
        .filter(b => b.stats)
        .map(b => ({
            id: b.id,
            ram: b.stats.ram_free_gb,
            cpu: b.stats.cpu_usage_percent,
            status: b.stats.status,
            score: calculateScore(b.stats)
        }))
        .sort((a, b) => b.score - a.score);

    const totalRam = activeBeesList.reduce((acc, b) => acc + b.ram, 0);

    const state = {
        type: 'HIVE_STATE',
        totalBees: activeBeesList.length,
        totalRam: totalRam.toFixed(2),
        bees: activeBeesList
    };

    if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(state));
}

// --- Broadcast Loop ---
setInterval(() => {
    // Send State to UI
    if (uiClients.size > 0) {
        uiClients.forEach(client => sendStateToClient(client));
    }

    // Console Leaderboard (keep for terminal users)
    if (bees.size > 0) {
        // Optional: reduce terminal noise if UI is primary
    }

}, 1000); // 1s updates for UI

server.listen(PORT, '0.0.0.0', () => {
    console.log(`👑 Queen Hive (HTTP+WS) listening on 0.0.0.0:${PORT}`);
});
