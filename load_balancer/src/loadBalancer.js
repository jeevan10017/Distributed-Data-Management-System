const express = require('express');
const { Pool } = require('pg');
const Docker = require('dockerode');
const axios = require('axios');
const cors = require('cors');
const ConsistentHashMap = require('./consistentHashing');

const app = express();
app.use(cors());
app.use(express.json());

// --- CONFIGURATION ---
const PORT = 5000;
const HEARTBEAT_INTERVAL = 10000; // 10 seconds
const MAX_FAIL_COUNT = 5;
const DOCKER_IMAGE_NAME = 'server-img:latest';

// --- DATABASE CONNECTION ---
const pool = new Pool({
    user: process.env.POSTGRES_USER || 'postgres',
    host: process.env.POSTGRES_HOST || 'localhost',
    database: process.env.POSTGRES_DB_NAME || 'postgres',
    password: process.env.POSTGRES_PASSWORD || 'postgres',
    port: process.env.POSTGRES_PORT || 5432,
});

// --- DOCKER SETUP ---
const docker = new Docker({ socketPath: '/var/run/docker.sock' });

// --- GLOBAL STATE ---
let schema = {};
let serverIdCounter = 0; // To assign unique IDs to new servers
const Servers = new ConsistentHashMap([]); // Main ring for load balancing servers
const shard_map = new Map(); // Maps shard_id -> ConsistentHashMap of servers
const heartbeat_fail_count = new Map(); // Maps server_hostname -> fail_count

// Utility to create a standardized error response
const errPayload = (message, status = 'failure') => ({ message, status });

// API to check server status
app.get('/status', async (req, res) => {
    try {
        const client = await pool.connect();
        const result = await client.query('SELECT * FROM ShardT');
        client.release();

        const serversToShards = {};
        for (const server of Servers.getServerList()) {
            serversToShards[server] = [];
        }

        shard_map.forEach((chMap, shardId) => {
            chMap.getServerList().forEach(server => {
                if (serversToShards[server]) {
                    serversToShards[server].push(shardId);
                }
            });
        });

        res.status(200).json({
            N: Servers.getServerList().length,
            schema,
            shards: result.rows,
            servers: serversToShards,
        });
    } catch (error) {
        res.status(500).json(errPayload(`Error getting status: ${error.message}`));
    }
});

// API to initialize the distributed database
app.post('/init', async (req, res) => {
    try {
        const { N, schema: reqSchema, shards, servers } = req.body;
        if (!N || !reqSchema || !shards || !servers) {
            return res.status(400).json(errPayload("Invalid payload. Missing N, schema, shards, or servers."));
        }

        // Reset global state
        schema = reqSchema;
        shard_map.clear();
        Servers.getServerList().forEach(s => Servers.remove(s));
        heartbeat_fail_count.clear();

        // 1. Write shard metadata to the database
        const client = await pool.connect();
        try {
            await client.query('BEGIN');
            await client.query('DELETE FROM ShardT');
            for (const shard of shards) {
                await client.query(
                    'INSERT INTO ShardT(stud_id_low, shard_id, shard_size) VALUES($1, $2, $3)',
                    [shard.stud_id_low, shard.shard_id, shard.shard_size]
                );
                // Initialize a consistent hash map for each shard
                shard_map.set(shard.shard_id, new ConsistentHashMap());
            }
            await client.query('COMMIT');
        } catch (e) {
            await client.query('ROLLBACK');
            throw e;
        } finally {
            client.release();
        }

        // 2. Spawn and configure server containers
        const spawnPromises = [];
        for (const serverName in servers) {
            const serverShards = servers[serverName];
            spawnPromises.push(spawnAndConfigureServer(serverName, serverShards));
        }
        await Promise.all(spawnPromises);

        res.status(200).json({ message: "Database configured successfully", status: "success" });
    } catch (error) {
        console.error(`Init failed: ${error.stack}`);
        res.status(500).json(errPayload(`Initialization failed: ${error.message}`));
    }
});

// API to write data
app.post('/write', async (req, res) => {
    // This is a simplified version. A full implementation would involve a 2-phase commit.
    // The load balancer determines the correct shard and forwards the request.
    const { data } = req.body;
    if (!data || !Array.isArray(data) || data.length === 0) {
        return res.status(400).json(errPayload("Invalid data payload."));
    }
    
    // Group entries by shard
    const writesByShard = new Map();
    const client = await pool.connect();
    try {
        for(const entry of data) {
            const shardResult = await client.query(
                `SELECT shard_id, valid_at FROM ShardT 
                 WHERE stud_id_low <= $1 AND $1 < stud_id_low + shard_size`,
                [entry.stud_id]
            );
            if(shardResult.rows.length === 0) {
                throw new Error(`No shard found for stud_id ${entry.stud_id}`);
            }
            const { shard_id, valid_at } = shardResult.rows[0];
            if(!writesByShard.has(shard_id)) {
                writesByShard.set(shard_id, { entries: [], valid_at });
            }
            writesByShard.get(shard_id).entries.push(entry);
        }
    } catch(e) {
        return res.status(500).json(errPayload(e.message));
    } finally {
        client.release();
    }
    
    // Forward writes to all replicas for each shard
    try {
        const writePromises = [];
        for (const [shardId, { entries, valid_at }] of writesByShard.entries()) {
            const shardServers = shard_map.get(shardId).getServerList();
            if (shardServers.length === 0) {
                throw new Error(`No servers available for shard ${shardId}`);
            }
            for (const server of shardServers) {
                const promise = axios.post(`http://${server}:5000/write`, {
                    shard: shardId,
                    data: entries,
                    valid_at
                });
                writePromises.push(promise);
            }
        }
        await Promise.all(writePromises);
        res.status(200).json({ message: `${data.length} entries written successfully`, status: "success" });
    } catch (error) {
        res.status(500).json(errPayload(`Write failed: ${error.message}`));
    }
});


// Add other routes (/read, /update, /del) here, they would follow a similar pattern:
// 1. Determine the relevant shard(s) from the request.
// 2. Use the shard_map to find an available server for that shard (using consistent hashing).
// 3. Forward the request to that server.
app.post('/read', async (req, res) => {
    const { stud_id } = req.body;
    if (!stud_id || !stud_id.low || !stud_id.high) {
        return res.status(400).json(errPayload("Invalid stud_id range payload."));
    }

    try {
        const client = await pool.connect();
        const shardResults = await client.query(
            `SELECT shard_id, valid_at FROM ShardT 
             WHERE (stud_id_low <= $2) AND ($1 < stud_id_low + shard_size)`,
            [stud_id.low, stud_id.high]
        );
        client.release();

        const readPromises = [];
        for (const row of shardResults.rows) {
            const { shard_id, valid_at } = row;
            const shardCH = shard_map.get(shard_id);
            if (!shardCH || shardCH.getServerList().length === 0) {
                console.warn(`No servers found for shard: ${shard_id}`);
                continue;
            }
            const server = shardCH.find(Math.random() * 10000); // Find a random server for the shard
            readPromises.push(
                axios.get(`http://${server}:5000/read`, {
                    data: { shard: shard_id, stud_id, valid_at }
                }).then(response => response.data.data) // Extract data from server response
            );
        }

        const results = await Promise.all(readPromises);
        const data = results.flat(); // Flatten array of arrays
        res.status(200).json({ shards_queried: shardResults.rows.map(r => r.shard_id), data, status: 'success' });

    } catch (error) {
        console.error("Read error:", error.message);
        res.status(500).json(errPayload(`Read failed: ${error.response ? error.response.data.message : error.message}`));
    }
});


// --- HELPER FUNCTIONS ---
async function spawnAndConfigureServer(serverName, shards) {
    serverIdCounter++;
    const serverId = serverIdCounter;

    console.log(`Spawning server: ${serverName} (ID: ${serverId}) for shards: ${shards.join(', ')}`);
   const container = await docker.createContainer({
        Image: DOCKER_IMAGE_NAME,
        name: serverName,
        hostname: serverName,
        HostConfig: {
            NetworkMode: 'LB_net',
        },
       
        Env: [
            `SERVER_ID=${serverId}`,
            `POSTGRES_PASSWORD=mysecretpassword` 
        ],
    });
    await container.start();

    // Wait for server to be responsive
    await new Promise(resolve => setTimeout(resolve, 5000)); // Simple delay

    // Configure the server with its shards
    await axios.post(`http://${serverName}:5000/config`, { shards });

    // Add server to global and shard-specific consistent hash maps
    Servers.add(serverName);
    shards.forEach(shardId => {
        if (shard_map.has(shardId)) {
            shard_map.get(shardId).add(serverName);
        }
    });
    heartbeat_fail_count.set(serverName, 0);
    console.log(`Server ${serverName} configured and added to the system.`);
}

async function handleFlatline(serverName) {
    console.error(`Server ${serverName} is down. Initiating recovery.`);
    
    // 1. Remove the dead server from all maps
    const failedServerShards = [];
    shard_map.forEach((chMap, shardId) => {
        if(chMap.getServerList().includes(serverName)) {
            failedServerShards.push(shardId);
            chMap.remove(serverName);
        }
    });
    Servers.remove(serverName);
    heartbeat_fail_count.delete(serverName);

    // 2. Remove the container
    try {
        const container = docker.getContainer(serverName);
        await container.remove({ force: true });
    } catch (error) {
        console.error(`Could not remove container ${serverName}: ${error.message}`);
    }

    // 3. Spawn a new server
    await spawnAndConfigureServer(serverName, failedServerShards);

    // 4. Restore data from replicas for each shard
    console.log(`Restoring data for respawned server ${serverName}`);
    for(const shardId of failedServerShards) {
        const replicaServers = shard_map.get(shardId).getServerList();
        if (replicaServers.length > 0) {
            const sourceServer = replicaServers[0]; // Pick the first available replica
            try {
                // Get data from replica
                const copyRes = await axios.get(`http://${sourceServer}:5000/copy`, { data: { shards: [shardId] } });
                const dataToRestore = copyRes.data[shardId];

                // Write data to new server
                if (dataToRestore && dataToRestore.length > 0) {
                    await axios.post(`http://${serverName}:5000/write`, {
                        shard: shardId,
                        data: dataToRestore,
                        admin: true // Special flag to bypass checks
                    });
                    console.log(`Successfully restored ${dataToRestore.length} entries for shard ${shardId} on ${serverName}`);
                }
            } catch (error) {
                console.error(`Failed to restore shard ${shardId} on ${serverName}: ${error.message}`);
            }
        } else {
             console.error(`FATAL: No replicas available for shard ${shardId}. Data may be lost.`);
        }
    }
}


// --- BACKGROUND TASKS ---
setInterval(async () => {
    const serversToCheck = Servers.getServerList();
    if (serversToCheck.length === 0) return;

    console.log(`Running heartbeat check on servers: ${serversToCheck.join(', ')}`);
    for (const serverName of serversToCheck) {
        try {
            await axios.get(`http://${serverName}:5000/heartbeat`, { timeout: 2000 });
            heartbeat_fail_count.set(serverName, 0); // Reset on success
        } catch (error) {
            const fails = (heartbeat_fail_count.get(serverName) || 0) + 1;
            heartbeat_fail_count.set(serverName, fails);
            console.warn(`Heartbeat fail for ${serverName}. Count: ${fails}`);
            if (fails >= MAX_FAIL_COUNT) {
                handleFlatline(serverName);
            }
        }
    }
}, HEARTBEAT_INTERVAL);

// --- START SERVER ---
app.listen(PORT, () => {
    console.log(`Load Balancer running on http://localhost:${PORT}`);
});