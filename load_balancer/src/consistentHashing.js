const crypto = require('crypto');

class ConsistentHashMap {
    constructor(hostnames = [], n_slots = 512, n_virtual = 9) {
        if (n_slots <= 0) throw new Error("Number of slots must be positive");
        if (n_virtual <= 0) throw new Error("Number of virtual nodes must be positive");

        this.n_slots = n_slots;
        this.n_virtual = n_virtual;
        this.slots = new Array(n_slots).fill(null);
        this.servers = new Map(); // hostname -> server_index
        this.server_slots = new Map(); // hostname -> [slot_indices]

        for (const hostname of hostnames) {
            this.add(hostname);
        }
    }

    _requestHash(i) {
        const hash = crypto.createHash('md5').update(String(i)).digest('hex');
        return parseInt(hash, 16);
    }

    _serverHash(i, j) {
        const hash = crypto.createHash('md5').update(`${i}-${j}`).digest('hex');
        return parseInt(hash, 16);
    }

    _getNextServerIdx() {
        const sortedIndices = Array.from(this.servers.values()).sort((a, b) => a - b);
        let nextIdx = 0;
        for (const idx of sortedIndices) {
            if (nextIdx !== idx) break;
            nextIdx++;
        }
        return nextIdx;
    }

    _findEmptySlot(initial_hash) {
        let i = 1;
        let idx = initial_hash % this.n_slots;
        while (this.slots[idx] !== null) {
            idx = (initial_hash + i) % this.n_slots; // Linear probing
            i++;
            if (i > this.n_slots) {
                throw new Error("Could not find an empty slot. The hash ring is full.");
            }
        }
        return idx;
    }

    add(hostname) {
        if (this.slots.filter(s => s === null).length < this.n_virtual) {
            throw new Error(`Insufficient slots to add new server ${hostname}.`);
        }
        if (this.servers.has(hostname)) {
            throw new Error(`Hostname '${hostname}' already present.`);
        }

        const server_idx = this._getNextServerIdx();
        this.servers.set(hostname, server_idx);
        this.server_slots.set(hostname, []);

        for (let virtual_idx = 0; virtual_idx < this.n_virtual; virtual_idx++) {
            const server_hash = this._serverHash(server_idx + 1, virtual_idx + 1);
            const slot_idx = this._findEmptySlot(server_hash);
            this.slots[slot_idx] = hostname;
            this.server_slots.get(hostname).push(slot_idx);
        }
    }

    remove(hostname) {
        if (!this.servers.has(hostname)) {
            throw new Error(`Hostname '${hostname}' not found.`);
        }
        this.servers.delete(hostname);
        const slots_to_clear = this.server_slots.get(hostname);
        for (const slot_idx of slots_to_clear) {
            this.slots[slot_idx] = null;
        }
        this.server_slots.delete(hostname);
    }

    find(request_id) {
        if (this.servers.size === 0) {
            throw new Error("No servers available to handle the request.");
        }
        let request_hash = this._requestHash(request_id) % this.n_slots;
        let original_hash = request_hash;
        
        // Find the next clockwise slot that is not empty
        while (this.slots[request_hash] === null) {
            request_hash = (request_hash + 1) % this.n_slots;
            if (request_hash === original_hash) {
                throw new Error("Could not find any server in the hash ring.");
            }
        }
        return this.slots[request_hash];
    }
    
    getServerList() {
        return Array.from(this.servers.keys());
    }
}

module.exports = ConsistentHashMap;