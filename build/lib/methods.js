"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.API_RETRY_COUNT = void 0;
exports.withTimeout = withTimeout;
exports.withRetry = withRetry;
exports.bytetoMb = bytetoMb;
exports.used_level = used_level;
exports.formatUptime = formatUptime;
exports.removeNamespace = removeNamespace;
exports.prepareNameForId = prepareNameForId;
exports.getHostSuffix = getHostSuffix;
exports.findState = findState;
const API_TIMEOUT_MS = 10000;
/** Anzahl der Wiederholungen in withRetry() für Ceph- und HA-Abfragen */
exports.API_RETRY_COUNT = 2;
/**
 * Führt fn() mit Timeout aus.
 *
 * @param adapter - Adapter-Instanz, deren Timer benutzt wird
 * @param fn - auszuführende Funktion
 */
async function withTimeout(adapter, fn) {
    let timer;
    try {
        return await Promise.race([
            fn(),
            new Promise((_, reject) => {
                timer = adapter.setTimeout(() => reject(new Error(`Timeout nach ${API_TIMEOUT_MS}ms`)), API_TIMEOUT_MS);
            }),
        ]);
    }
    finally {
        adapter.clearTimeout(timer);
    }
}
/**
 * Retry-Wrapper mit Timeout für async Funktionen.
 *
 * @param adapter - Adapter-Instanz, deren Timer und Log benutzt werden
 * @param fn - auszuführende Funktion
 * @param retries - Anzahl der Wiederholungen nach dem ersten Versuch
 * @param label - Bezeichnung für das Log
 */
async function withRetry(adapter, fn, retries, label) {
    for (let i = 0;; i++) {
        try {
            return await withTimeout(adapter, fn);
        }
        catch (err) {
            if (i >= retries) {
                throw err;
            }
            adapter.log.debug(`${label}: Retry ${i + 1}/${retries} nach Fehler: ${err.message}`);
        }
    }
}
/**
 * Wandelt Bytes in MiB um.
 *
 * @param val - Wert in Bytes
 */
function bytetoMb(val) {
    return Math.round(val / 1048576);
}
/**
 * Berechnet den prozentualen Anteil (0–100).
 * Gibt 0 zurück wenn total = 0, um NaN/Infinity zu vermeiden.
 *
 * @param vala - Anteil
 * @param valb - Gesamtwert
 */
function used_level(vala, valb) {
    if (!valb) {
        return 0;
    }
    return Math.round((vala / valb) * 10000) / 100;
}
/**
 * Macht aus einer Laufzeit in Sekunden einen Text für die Anzeige. Er zeigt die zwei größten Einheiten und
 * ändert sich deshalb selten, auch wenn der Adapter im Sekundentakt abfragt.
 *
 * @param seconds - Laufzeit in Sekunden
 * @returns zum Beispiel `3 d 4 h`, `4 h 12 min` oder `< 1 min`. Leer, wenn die Maschine nicht läuft.
 */
function formatUptime(seconds) {
    if (!seconds || seconds < 0) {
        return '';
    }
    const days = Math.floor(seconds / 86400);
    const hours = Math.floor((seconds % 86400) / 3600);
    const minutes = Math.floor((seconds % 3600) / 60);
    if (days) {
        return `${days} d ${hours} h`;
    }
    if (hours) {
        return `${hours} h ${minutes} min`;
    }
    return minutes ? `${minutes} min` : '< 1 min';
}
/**
 * Entfernt den Adapter-Namespace-Prefix aus einer State-ID.
 *
 * @param this - Adapter-Instanz
 * @param this.namespace - Namespace des Adapters
 * @param id - State-ID
 */
function removeNamespace(id) {
    const re = new RegExp(`^${this.namespace}\\.`);
    return id.replace(re, '');
}
/**
 * Ersetzt ALLE Punkte in einem Wert durch Bindestriche (für State-IDs).
 * Vorher: "vm.1.2" → "vm-1.2"  (nur erster Punkt)
 * Jetzt:  "vm.1.2" → "vm-1-2"  (alle Punkte)
 *
 * Absicht: Ein fehlender Name wird zu 'undefined'. setMachines() erkennt daran
 * Maschinen, zu denen Proxmox keine Details liefert.
 *
 * @param val - Name
 */
function prepareNameForId(val) {
    return String(val).replace(/\./g, '-');
}
/**
 * Ermittelt den Host-Zusatz einer Objekt-ID.
 *
 * Einzel-Hosts wissen nichts voneinander und heißen oft gleich (`pve`). Melden mehrere Instanzen dieselbe
 * ID, bekommen alle `_<hostId>`, sonst bleibt die ID unverändert. Einmal vergeben, bleibt der Zusatz,
 * solange der Channel existiert: Sonst wechselte die ID, sobald der andere Host nicht antwortet.
 *
 * @param ctx - Adapter-Instanz
 * @param inst - Proxmox-Instanz, zu der die ID gehört
 * @param relativeId - ID ohne Namespace und ohne Host-Zusatz
 * @returns `_<hostId>` oder eine leere Zeichenkette
 */
function getHostSuffix(ctx, inst, relativeId) {
    if (!inst) {
        return '';
    }
    const suffix = `_${inst.hostId}`;
    if (ctx.objects[`${ctx.namespace}.${relativeId}${suffix}`]) {
        return suffix;
    }
    for (const [other, ids] of ctx.instanceIds) {
        if (other !== inst && ids.has(relativeId)) {
            return suffix;
        }
    }
    return '';
}
/**
 * Bildet State-Definitionen aus einem Proxmox-Statusobjekt.
 * Gibt ein Array von [sid, key, type, value] Tupeln zurück.
 *
 * @param sid - State-Basis-ID
 * @param states - Statusobjekt aus der Proxmox-API
 */
function findState(sid, states) {
    const result = [];
    // Byte-Werte → MiB (size)
    const sizeKeys = new Set([
        'mem',
        'maxmem',
        'balloon',
        'balloon_min',
        'disk',
        'maxdisk',
        'swap',
        'maxswap',
        'used',
        'total',
        'avail',
    ]);
    // Sekunden-Werte (time)
    const timeKeys = new Set(['uptime', 'cttime']);
    // Byte-Raten → Bytes behalten (sizeb)
    const sizebKeys = new Set(['netin', 'netout', 'diskread', 'diskwrite']);
    // Ganzzahl-Werte (default_num)
    const numKeys = new Set(['pid', 'vmid', 'cpus', 'shared', 'enabled', 'active']);
    // Text-Werte
    const textKeys = new Set(['content', 'type', 'status', 'volid', 'parent', 'format']);
    for (const [key, value] of Object.entries(states)) {
        if (value === null || value === undefined) {
            continue;
        }
        // ── Abgeleitete Level-States ──────────────────────────────────────
        if (key === 'mem' && states.maxmem) {
            result.push([sid, 'mem_lev', 'level', used_level(states.mem, states.maxmem)]);
        }
        if (key === 'disk' && states.maxdisk) {
            result.push([sid, 'disk_lev', 'level', used_level(states.disk, states.maxdisk)]);
        }
        if (key === 'used' && states.total !== undefined) {
            result.push([sid, 'used_lev', 'level', used_level(states.used, states.total)]);
        }
        if (key === 'swap' && states.maxswap) {
            result.push([sid, 'swap_lev', 'level', used_level(states.swap, states.maxswap)]);
        }
        if (key === 'uptime') {
            result.push([sid, 'uptime_text', 'text', formatUptime(value)]);
        }
        // ── Primäre Werte ─────────────────────────────────────────────────
        if (sizeKeys.has(key)) {
            result.push([sid, key, 'size', bytetoMb(value)]);
        }
        else if (timeKeys.has(key)) {
            result.push([sid, key, 'time', value]);
        }
        else if (sizebKeys.has(key)) {
            result.push([sid, key, 'sizeb', value]);
        }
        else if (key === 'cpu') {
            result.push([sid, key, 'level', Math.round(value * 10000) / 100]);
        }
        else if (numKeys.has(key)) {
            // Proxmox liefert diese Werte teils als Zahl, teils als String
            result.push([sid, key, 'default_num', parseInt(value, 10)]);
        }
        else if (textKeys.has(key)) {
            result.push([sid, key, 'text', value]);
        }
    }
    return result;
}
//# sourceMappingURL=methods.js.map