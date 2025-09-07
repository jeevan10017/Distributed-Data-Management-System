const express = require('express');
const { Pool } = require('pg');

const app = express();
app.use(express.json());

// --- CONFIGURATION ---
const PORT = 5000;
const SERVER_ID = process.env.SERVER_ID || 'N/A';

// --- DATABASE CONNECTION ---
const pool = new Pool({
    user: process.env.POSTGRES_USER || 'postgres',
    host: 'localhost', // Server connects to its own local DB
    database: process.env.POSTGRES_DB_NAME || 'postgres',
    password: process.env.POSTGRES_PASSWORD || 'postgres',
    port: 5432,
});

// Utility for error responses
const errPayload = (message, status = 'failure') => ({ message, status });

// --- API ENDPOINTS ---

// Simple endpoint to identify the server
app.get('/home', (req, res) => {
    res.status(200).json({
        message: `Hello from Server: ${SERVER_ID}`,
        status: "successful"
    });
});

// Health check endpoint for the load balancer
app.get('/heartbeat', (req, res) => {
    res.status(200).send();
});

// Configures the server to handle specific shards
app.post('/config', async (req, res) => {
    const { shards } = req.body;
    if (!shards || !Array.isArray(shards)) {
        return res.status(400).json(errPayload("Invalid payload: 'shards' array is required."));
    }
    const client = await pool.connect();
    try {
        await client.query('BEGIN');
        for (const shardId of shards) {
            await client.query('INSERT INTO TermT (shard_id) VALUES ($1) ON CONFLICT (shard_id) DO NOTHING', [shardId]);
        }
        await client.query('COMMIT');
        res.status(200).json({ message: `Server ${SERVER_ID} configured for shards: ${shards.join(', ')}`, status: 'success' });
    } catch (e) {
        await client.query('ROLLBACK');
        res.status(500).json(errPayload(`Configuration failed: ${e.message}`));
    } finally {
        client.release();
    }
});

// Endpoint to provide data for replication
app.get('/copy', async (req, res) => {
    const { shards } = req.body;
    if (!shards || !Array.isArray(shards)) {
        return res.status(400).json(errPayload("Invalid payload: 'shards' array is required."));
    }
    try {
        const responseData = {};
        for (const shardId of shards) {
            const result = await pool.query('SELECT stud_id, stud_name, stud_marks FROM StudT WHERE shard_id = $1 AND deleted_at IS NULL', [shardId]);
            responseData[shardId] = result.rows;
        }
        res.status(200).json(responseData);
    } catch (error) {
        res.status(500).json(errPayload(`Could not copy data: ${error.message}`));
    }
});

// Writes data to a specific shard
app.post('/write', async (req, res) => {
    const { shard, data, valid_at, admin = false } = req.body;
    const client = await pool.connect();
    try {
        await client.query('BEGIN');
        
        let new_valid_at;
        if (admin) {
            new_valid_at = valid_at || 0;
        } else {
            const termResult = await client.query('SELECT term FROM TermT WHERE shard_id = $1', [shard]);
            const current_term = termResult.rows[0].term;
            new_valid_at = Math.max(current_term, valid_at) + 1;
        }

        for (const entry of data) {
            await client.query(
                'INSERT INTO StudT(stud_id, stud_name, stud_marks, shard_id, created_at) VALUES($1, $2, $3, $4, $5)',
                [entry.stud_id, entry.stud_name, entry.stud_marks, shard, new_valid_at]
            );
        }
        await client.query('UPDATE TermT SET term = $1 WHERE shard_id = $2', [new_valid_at, shard]);
        await client.query('COMMIT');
        res.status(200).json({ message: "Data written successfully", valid_at: new_valid_at, status: "success" });
    } catch (e) {
        await client.query('ROLLBACK');
        res.status(500).json(errPayload(`Write failed: ${e.message}`));
    } finally {
        client.release();
    }
});

// Reads data from a specific shard within a given range
app.get('/read', async (req, res) => {
    const { shard, stud_id } = req.body;
    const client = await pool.connect();
    try {
        const result = await client.query(
            'SELECT stud_id, stud_name, stud_marks FROM StudT WHERE shard_id = $1 AND deleted_at IS NULL AND stud_id >= $2 AND stud_id <= $3',
            [shard, stud_id.low, stud_id.high]
        );
        res.status(200).json({ data: result.rows });
    } catch(e) {
        res.status(500).json(errPayload(`Read failed: ${e.message}`));
    } finally {
        client.release();
    }
});

// Similarly, add /update and /del endpoints that perform soft deletes and atomic updates.

// --- START SERVER ---
app.listen(PORT, '0.0.0.0', () => {
    console.log(`Server ${SERVER_ID} running on port ${PORT}`);
});