"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.ProxmoxUtils = void 0;
const node_https_1 = require("node:https");
const axios_1 = __importDefault(require("axios"));
class ProxmoxUtils {
    adapter;
    nodeList;
    name = '';
    server = '';
    password = '';
    nodeURL = '';
    /** Kennung dieser Instanz für Objekt-IDs und `native.host` der Buttons. Darf keine Punkte enthalten. */
    hostId;
    /** Adresse des ersten Knotens, zum Anzeigen. Der Port steht nur dabei, wenn er nicht 8006 ist. */
    address;
    _ticket = '';
    _csrf = '';
    authType = 'password';
    tokenId = '';
    tokenSecret = '';
    currentIpId = -1;
    responseCache = {};
    sharedMap = {};
    stopped = false;
    httpsAgent;
    /**
     * @param adapter - Adapter-Instanz
     * @param nodeList - Knoten dieser Instanz. Mehrere nur bei einem Cluster (Failover).
     * @param hostId - feste Kennung. Ohne Angabe wird sie aus Adresse und Port des ersten Knotens gebildet.
     */
    constructor(adapter, nodeList, hostId) {
        this.adapter = adapter;
        this.nodeList = nodeList;
        const { realmIp, realmPort } = nodeList[0];
        this.address = Number(realmPort) === 8006 ? String(realmIp) : `${realmIp}:${realmPort}`;
        this.hostId = hostId ?? this.address.replace(/[^\w-]/g, '-');
        this._initUrlMain(); // stiller Initialaufruf – kein warn-Log
        // Proxmox läuft üblicherweise mit einem selbstsignierten Zertifikat
        this.httpsAgent = new node_https_1.Agent({ rejectUnauthorized: false, keepAlive: true });
    }
    /**
     * Setzt URL/Credentials ohne Log-Ausgabe (nur für den Konstruktor).
     */
    _initUrlMain() {
        this.currentIpId = 0;
        this._applyNodeConfig(this.currentIpId);
    }
    /**
     * Wechselt auf den nächsten Proxmox-Knoten (Round-Robin Failover).
     * Wird nur aufgerufen wenn nodeList.length >= 2 (gesichert durch _getData).
     */
    setNextUrlMain() {
        const previousId = this.currentIpId;
        this.currentIpId = (this.currentIpId + 1) % this.nodeList.length;
        this._applyNodeConfig(this.currentIpId);
        this.adapter.log.warn(`Failover: Wechsel von Knoten ${previousId} → ${this.currentIpId} (${this.nodeURL})`);
        return true;
    }
    /**
     * Übernimmt die Verbindungsparameter eines Knotens aus der nodeList.
     *
     * @param index - Index in der nodeList
     */
    _applyNodeConfig(index) {
        const node = this.nodeList[index];
        this.name = node.realmUser;
        this.password = node.realmPassword || '';
        this.server = node.realm;
        this.nodeURL = `https://${node.realmIp}:${node.realmPort}/api2/json`;
        this.authType = node.authType || 'password';
        this.tokenId = node.realmTokenId || '';
        this.tokenSecret = node.realmTokenSecret || '';
    }
    resetResponseCache() {
        this.responseCache = {};
        this.sharedMap = {};
    }
    async getNodes() {
        const cacheKey = `/nodes`;
        try {
            const data = await this._getData(cacheKey, 'get', null, false, 'node');
            if (data && typeof data === 'object' && Array.isArray(data.data)) {
                return data.data;
            }
            return [];
        }
        catch (error) {
            this._rethrowIfStopped(error);
            throw new Error(`getNodes fehlgeschlagen: ${error.message}`);
        }
    }
    async getNodeStatus(node, useCache = false) {
        const cacheKey = `/nodes/${node}/status`;
        if (useCache && this.responseCache[cacheKey]) {
            return JSON.parse(JSON.stringify(this.responseCache[cacheKey]));
        }
        try {
            const data = await this._getData(cacheKey, 'get', null, false, 'node');
            if (data && typeof data === 'object') {
                this.responseCache[cacheKey] = data.data;
                return data.data;
            }
        }
        catch (error) {
            this._rethrowIfStopped(error);
            throw new Error(`getNodeStatus fehlgeschlagen für Node "${node}": ${error.message}`);
        }
    }
    async getNodeDisks(node, useCache = false) {
        const cacheKey = `/nodes/${node}/disks/list`;
        if (useCache && this.responseCache[cacheKey]) {
            return JSON.parse(JSON.stringify(this.responseCache[cacheKey]));
        }
        try {
            const data = await this._getData(cacheKey, 'get', null, false, 'nodeDisks');
            if (data && typeof data === 'object' && Array.isArray(data.data)) {
                this.responseCache[cacheKey] = data.data;
                return data.data;
            }
            return [];
        }
        catch (error) {
            this._rethrowIfStopped(error);
            throw new Error(`getNodeDisks failed for node "${node}": ${error.message}`);
        }
    }
    async getNodeDisksSmart(node, disk) {
        const cacheKey = `/nodes/${node}/disks/smart?disk=${disk}`;
        try {
            const data = await this._getData(cacheKey, 'get', null, false, 'disk');
            if (data && typeof data === 'object') {
                return data;
            }
            return null;
        }
        catch (error) {
            this.adapter.log.debug(`getNodeDisksSmart failed for "${disk}" on node "${node}": ${error.message}`);
            return null;
        }
    }
    async getCephInformation() {
        const cacheKey = `/cluster/ceph/status`;
        try {
            const data = await this._getData(cacheKey, 'get', null, false, 'ceph');
            if (data && typeof data === 'object' && data.data !== undefined) {
                return data;
            }
            return null;
        }
        catch (error) {
            this._rethrowIfStopped(error);
            return null;
        }
    }
    async getHAStatusInformation() {
        const cacheKey = `/cluster/ha/status/current`;
        try {
            const data = await this._getData(cacheKey, 'get', null, false, 'ha');
            if (data && typeof data === 'object' && Array.isArray(data.data)) {
                return data;
            }
            return null;
        }
        catch (error) {
            this._rethrowIfStopped(error);
            return null;
        }
    }
    async getClusterResources(useCache = false) {
        const cacheKey = '/cluster/resources';
        if (useCache && this.responseCache[cacheKey]) {
            return JSON.parse(JSON.stringify(this.responseCache[cacheKey]));
        }
        try {
            const data = await this._getData(cacheKey, 'get', null, false, 'cluster');
            if (data && typeof data === 'object' && Array.isArray(data.data)) {
                this.responseCache[cacheKey] = data.data;
                return data.data;
            }
            return [];
        }
        catch (error) {
            this._rethrowIfStopped(error);
            throw new Error(`getClusterResources fehlgeschlagen: ${error.message}`);
        }
    }
    async getResourceStatus(node, type, ID, useCache = false) {
        const cacheKey = `/nodes/${node}/${type}/${ID}/status/current`;
        if (useCache && this.responseCache[cacheKey]) {
            return JSON.parse(JSON.stringify(this.responseCache[cacheKey]));
        }
        try {
            const data = await this._getData(cacheKey, 'get', null, false, 'resource');
            if (data && typeof data === 'object') {
                this.responseCache[cacheKey] = data.data;
                return data.data;
            }
            return null;
        }
        catch (error) {
            this._rethrowIfStopped(error);
            throw new Error(`getResourceStatus fehlgeschlagen für ${type}/${ID} auf ${node}: ${error.message}`);
        }
    }
    async getBackupStatus(node, storage) {
        const cacheKey = `/nodes/${node}/storage/${storage}/content`;
        try {
            const data = await this._getData(cacheKey, 'get', null, false, 'storage');
            if (data && typeof data === 'object' && Array.isArray(data.data)) {
                return data.data;
            }
            return [];
        }
        catch (error) {
            this._rethrowIfStopped(error);
            throw new Error(`getBackupStatus fehlgeschlagen für ${storage} auf ${node}: ${error.message}`);
        }
    }
    async getStorageStatus(node, ID, shared, useCache = true) {
        const cacheKey = `/nodes/${shared ? 'SHARED' : node}/storage/${ID}/status`;
        if (useCache && this.responseCache[cacheKey]) {
            return JSON.parse(JSON.stringify(this.responseCache[cacheKey]));
        }
        if (shared) {
            node = this.sharedMap[cacheKey] || (this.sharedMap[cacheKey] = node);
        }
        try {
            const storageKey = `/nodes/${node}/storage/${ID}/status`;
            const data = await this._getData(storageKey, 'get', null, false, 'storage');
            if (data && typeof data === 'object' && data.data != null) {
                this.responseCache[cacheKey] = data.data;
                return data.data;
            }
            throw new Error(`Leere Antwort für Storage "${ID}" auf Node "${node}" (HTTP 200 aber data=null)`);
        }
        catch (error) {
            this._rethrowIfStopped(error);
            throw new Error(`getStorageStatus für "${ID}" auf "${node}" fehlgeschlagen: ${error.message}`);
        }
    }
    async qemuStart(node, type, ID) {
        return this._getData(`/nodes/${node}/${type}/${ID}/status/start`, 'post');
    }
    async qemuStop(node, type, ID) {
        return this._getData(`/nodes/${node}/${type}/${ID}/status/stop`, 'post');
    }
    async qemuShutdown(node, type, ID) {
        return this._getData(`/nodes/${node}/${type}/${ID}/status/shutdown`, 'post');
    }
    async qemuReset(node, type, ID) {
        return this._getData(`/nodes/${node}/${type}/${ID}/status/reset`, 'post');
    }
    async qemuSuspend(node, type, ID) {
        return this._getData(`/nodes/${node}/${type}/${ID}/status/suspend`, 'post');
    }
    async qemuResume(node, type, ID) {
        return this._getData(`/nodes/${node}/${type}/${ID}/status/resume`, 'post');
    }
    async qemuReboot(node, type, ID) {
        return this._getData(`/nodes/${node}/${type}/${ID}/status/reboot`, 'post');
    }
    /**
     * Verfügbare Paket-Updates eines Nodes. Proxmox liest sie aus seiner Paketliste, die es einmal am Tag
     * selbst aktualisiert. Braucht das Recht Sys.Audit. Fehler kommen unverändert, mit der HTTP-Antwort.
     *
     * @param node - Node-Name
     */
    async getNodeUpdates(node) {
        const data = await this._getData(`/nodes/${node}/apt/update`, 'get', null, false, 'node');
        if (!Array.isArray(data?.data)) {
            throw new Error(`Invalid update list received for node ${node}`);
        }
        return data.data;
    }
    /**
     * Startet `apt-get update` auf einem Node. Braucht das Recht Sys.Modify.
     *
     * @param node - Node-Name
     * @returns die UPID der gestarteten Aufgabe in `data`
     */
    async refreshNodeUpdates(node) {
        return this._getData(`/nodes/${node}/apt/update`, 'post');
    }
    /**
     * @param node - Node-Name
     * @param upid - Kennung der Aufgabe
     */
    async getTaskStatus(node, upid) {
        const data = await this._getData(`/nodes/${node}/tasks/${encodeURIComponent(upid)}/status`, 'get', null, false, 'node');
        return data?.data;
    }
    async nodeReboot(node) {
        return this._getData(`/nodes/${node}/status`, 'post', 'command=reboot');
    }
    async nodeShutdown(node) {
        return this._getData(`/nodes/${node}/status`, 'post', 'command=shutdown');
    }
    /**
     * Wartet über einen Adapter-Timer. Fährt der Adapter gerade herunter, liefert setTimeout() keinen
     * Timer. Dann geht es sofort weiter, und der nächste _getData()-Aufruf bricht mit STOPPED ab.
     *
     * @param ms - Wartezeit in Millisekunden
     */
    _delay(ms) {
        return new Promise(resolve => {
            if (!this.adapter.setTimeout(resolve, ms)) {
                resolve();
            }
        });
    }
    /**
     * @param url - Pfad relativ zur API-Basis-URL
     * @param method - HTTP-Methode
     * @param data - Request-Body
     * @param retry - true, wenn nach einem 401 bereits ein neues Ticket geholt wurde
     * @param additional - Herkunft der Anfrage (wird nur durchgereicht)
     * @param failoverAttempts - Anzahl bereits durchgeführter Knoten-Wechsel
     * @param _retryAttempts5xx - Anzahl bereits durchgeführter 5xx-Retries
     */
    async _getData(url, method, data = null, retry = false, additional = null, failoverAttempts = 0, _retryAttempts5xx = 0) {
        if (this.stopped) {
            throw new Error('STOPPED');
        }
        const pathU = url || '';
        try {
            const isTokenAuth = this.authType === 'token';
            const headers = isTokenAuth
                ? { Authorization: this._ticket }
                : {
                    CSRFPreventionToken: this._csrf,
                    Cookie: this._ticket,
                };
            const response = await (0, axios_1.default)({
                method,
                baseURL: this.nodeURL,
                url: pathU,
                data,
                timeout: 10000,
                headers,
                validateStatus: status => status === 200 || status === 401 || (status >= 500 && status <= 599),
                httpsAgent: this.httpsAgent,
            });
            this.adapter.log.debug(`received ${response.status} response from ${pathU} with content: ${JSON.stringify(response.data)}`);
            if (response.status >= 500 && response.status <= 599) {
                // Proxmox liefert bei Fehlern oft eine Meldung in response.data.errors oder response.data.message
                const proxmoxMsg = response.data?.errors
                    ? Object.values(response.data.errors).join(', ')
                    : response.data?.message || response.data?.data || '';
                const errMsg = proxmoxMsg
                    ? `HTTP ${response.status}: ${String(proxmoxMsg)}`
                    : `HTTP ${response.status}`;
                const err = new Error(errMsg);
                err.response = response;
                // Retry-Logik für HTTP 5xx Fehler (konfigurierbar via adapter.config)
                const maxRetries5xx = this.adapter?.config?.retryCount5xx ?? 2;
                const baseDelay5xx = this.adapter?.config?.retryDelay5xx ?? 1000;
                if (_retryAttempts5xx < maxRetries5xx) {
                    const delay = baseDelay5xx * 2 ** _retryAttempts5xx;
                    this.adapter.log.warn(`_getData: HTTP ${response.status} auf "${pathU}", ` +
                        `Retry ${_retryAttempts5xx + 1}/${maxRetries5xx} in ${delay}ms...`);
                    await this._delay(delay);
                    return this._getData(url, method, data, retry, additional, failoverAttempts, _retryAttempts5xx + 1);
                }
                // Alle Retries erschöpft → Fehler werfen, der im catch-Block Failover triggert
                this.adapter.log.warn(`_getData: HTTP ${response.status} auf "${pathU}" – ` +
                    `alle ${maxRetries5xx} Retries erschöpft, versuche Failover...`);
                throw err;
            }
            if (response.status === 401 && !retry) {
                if (isTokenAuth) {
                    // Token ist ungültig – kein Retry sinnvoll
                    this.adapter.log.error('API-Token auth fehlgeschlagen (401). Bitte Token-ID und Secret prüfen.');
                    throw new Error('TOKEN_AUTH_FAILED');
                }
                // Session abgelaufen → neues Ticket holen, einmal wiederholen
                this.adapter.log.debug('_getData: Session abgelaufen (401), hole neues Ticket...');
                await this.ticket();
                return this._getData(url, method, data, true, additional, failoverAttempts);
            }
            return response.data;
        }
        catch (e) {
            const error = e;
            // Prüfen ob Failover in Frage kommt:
            //   Fall A: Axios-Netzwerkfehler ohne Response (Timeout, ECONNREFUSED, ENOTFOUND …)
            //   Fall B: HTTP-5xx-Fehler nach erschöpften Retries (err.response mit status >= 500)
            const isAxiosNetError = axios_1.default.isAxiosError(error) && !error.response;
            const isHttp5xxError = error.response && error.response.status >= 500 && error.response.status <= 599;
            if (isAxiosNetError || isHttp5xxError) {
                // Node-spezifische Endpunkte: Failover ist sinnlos, da alle Cluster-Nodes
                // die API intern zum Ziel-Node proxieren. Wenn der Ziel-Node offline ist,
                // liefert pveproxy HTTP 595 ("target node unreachable") – alle Cluster-Nodes
                // antworten gleich, weil sie zur selben Ziel-Node proxieren.
                // → Für Netzwerkfehler UND HTTP 5xx (inkl. 595) sofort Fehler werfen.
                const nodeSpecificPattern = /^\/nodes\/(?!SHARED\b)[^/]+\/.+/;
                if (nodeSpecificPattern.test(url)) {
                    this.adapter.log.debug(`_getData: Node-spezifischer Endpunkt "${url}" - kein Failover möglich, Ziel-Node nicht erreichbar`);
                    throw error;
                }
                const maxFailovers = this.nodeList.length - 1;
                if (failoverAttempts >= maxFailovers) {
                    // Alle Knoten wurden versucht – aufgeben
                    const errorType = isHttp5xxError ? `HTTP ${error.response.status}` : error.message;
                    const msg = `Failover erschöpft: Alle ${this.nodeList.length} Proxmox-Knoten nicht erreichbar (${errorType})`;
                    this.adapter.log.error(msg);
                    throw new Error(msg);
                }
                this.setNextUrlMain();
                const errorDesc = isHttp5xxError ? `HTTP ${error.response.status}` : error.message;
                this.adapter.log.warn(`_getData: Fehler auf "${pathU}" (${errorDesc}) – versuche nächsten Knoten [${this.currentIpId}] ${this.nodeURL}...`);
                try {
                    await this.ticket();
                }
                catch (ticketErr) {
                    // Ticket für neuen Knoten fehlgeschlagen → weiter zur nächsten Failover-Iteration
                    this.adapter.log.warn(`_getData: Ticket für Knoten [${this.currentIpId}] fehlgeschlagen (${ticketErr.message}) – nächste Iteration...`);
                    return this._getData(url, method, data, false, additional, failoverAttempts + 1);
                }
                return this._getData(url, method, data, false, additional, failoverAttempts + 1);
            }
            throw error;
        }
    }
    async ticket() {
        if (this.authType === 'token') {
            // API-Token auth: kein HTTP-Call nötig – Authorization-Header direkt setzen
            // Format: PVEAPIToken=USER@REALM!TOKENID=SECRET
            this._ticket = `PVEAPIToken=${encodeURIComponent(this.name)}@${encodeURIComponent(this.server)}!${this.tokenId}=${this.tokenSecret}`;
            this._csrf = ''; // kein CSRF bei Token-Auth
            this.adapter.log.debug(`Token-Auth: Authorization Header gesetzt für ${this.name}@${this.server}!${this.tokenId}`);
            return;
        }
        const data = await this._getTicket();
        this.adapter.log.debug(`Updating ticket to "${data.ticket}" and CSRF to "${data.CSRFPreventionToken}"`);
        this._ticket = `PVEAuthCookie=${data.ticket}`;
        this._csrf = data.CSRFPreventionToken;
    }
    async _getTicket() {
        const url = `/access/ticket?username=${encodeURIComponent(this.name)}@${encodeURIComponent(this.server)}&password=${encodeURIComponent(this.password)}`;
        let response;
        try {
            response = await (0, axios_1.default)({
                method: 'post',
                baseURL: this.nodeURL,
                url,
                timeout: 5000,
                httpsAgent: this.httpsAgent,
            });
        }
        catch (e) {
            const error = e;
            if (error.response) {
                this.adapter.log.warn(`Error received ${error.response.status} response from proxmox with content: ${JSON.stringify(error.response.data)}`);
                throw new Error(`HTTP_${error.response.status}`);
            }
            else if (error.request) {
                this.adapter.log.warn(`No response from Proxmox [${this.nodeURL}] (timeout or network error): ${error.message}`);
                throw new Error(`NETWORK_ERROR: ${error.message}`);
            }
            else {
                this.adapter.log.error(`Response error: ${error.message}`);
                throw new Error(`REQUEST_ERROR: ${error.message}`);
            }
        }
        this.adapter.log.debug(`received ${response.status} response from proxmox with content: ${JSON.stringify(response.data)}`);
        if (!response?.data?.data?.ticket || !response?.data?.data?.CSRFPreventionToken) {
            this.adapter.log.error(`${response.status}: wrong User data, could not log in, please try again with correct user and pw`);
            throw new Error('INVALID_RESPONSE');
        }
        return response.data.data;
    }
    /**
     * Wirft den Fehler unverändert weiter, wenn der Adapter gestoppt wurde.
     * Verhindert, dass STOPPED in einen neuen Error eingewickelt wird.
     *
     * @param error - gefangener Fehler
     */
    _rethrowIfStopped(error) {
        if (error.message === 'STOPPED' || this.stopped) {
            throw error;
        }
    }
    stop() {
        this.stopped = true;
    }
}
exports.ProxmoxUtils = ProxmoxUtils;
//# sourceMappingURL=proxmox.js.map