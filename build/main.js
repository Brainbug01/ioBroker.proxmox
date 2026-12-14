"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
const utils = __importStar(require("@iobroker/adapter-core"));
const _ceph = __importStar(require("./lib/ceph"));
const DeviceManagement_1 = __importDefault(require("./lib/DeviceManagement"));
const _ha = __importStar(require("./lib/ha"));
const _methods = __importStar(require("./lib/methods"));
const _nodes = __importStar(require("./lib/nodes"));
const proxmox_1 = require("./lib/proxmox");
const translations = __importStar(require("./lib/translations"));
const updates_1 = require("./lib/updates");
const _vms = __importStar(require("./lib/vms"));
const widgets_1 = require("./lib/widgets");
const ADAPTER_NAME = 'proxmox';
/** Abstand der ersten Abfrage zum Start: getNodes() hat die Daten gerade erst abgefragt */
const FIRST_POLL_DELAY_MS = 1000;
/** Kleinstes Intervall der Update-Prüfung in Minuten */
const MIN_UPDATE_CHECK_MINUTES = 10;
const KERNEL_UPDATE_CHECK_MS = 60 * 60 * 1000;
class Proxmox extends utils.Adapter {
    /** Die aktuell verarbeitete Instanz. Wird in sendRequest() und getNodes() umgesetzt. */
    proxmox = null;
    objects = {};
    nodesList = [];
    /** Nodes die gemeinsam als Cluster fungieren (Failover-Gruppe) */
    clusterNodesList = [];
    /** Nodes die einzeln und unabhängig abgefragt werden */
    individualNodesList = [];
    /** Alle ProxmoxUtils-Instanzen (1 pro Gruppe/Einzelnode) */
    proxmoxInstances = [];
    /**
     * Mapping: Node-Name (z.B. "pve") → ProxmoxUtils-Instanz
     * Wird nach getNodes() befüllt, damit onStateChange die richtige Instanz nutzt.
     */
    nodeInstanceMap = {};
    instanceIds = new Map();
    /** Zeitpunkt der letzten Update-Prüfung je Instanz, siehe isUpdateCheckDue() */
    lastUpdateCheck = new Map();
    kernelUpdateTimer;
    offlineResourceStatus = {
        uptime: 0,
        disk: 0,
        netout: 0,
        netin: 0,
        diskread: 0,
        cpu: 0,
        diskwrite: 0,
        pid: 0,
        mem: 0,
        swap: 0,
        status: '',
        type: '',
        name: '',
        vmid: 0,
    };
    requestInterval = null;
    stopping = false;
    _systemLang;
    // lib/methods
    used_level = _methods.used_level;
    bytetoMb = _methods.bytetoMb;
    removeNamespace = _methods.removeNamespace.bind(this);
    prepareNameForId = _methods.prepareNameForId;
    findState = _methods.findState;
    // lib/nodes
    createNodes = _nodes.createNodes.bind(this);
    setNodes = _nodes.setNodes.bind(this);
    // lib/vms
    createVM = _vms.createVM.bind(this);
    setMachines = _vms.setMachines.bind(this);
    // lib/ceph
    createCeph = _ceph.createCeph.bind(this);
    setCeph = _ceph.setCeph.bind(this);
    // lib/ha
    createHA = _ha.createHA.bind(this);
    setHA = _ha.setHA.bind(this);
    /** Hört selbst auf `dm:`-Nachrichten */
    deviceManagement;
    constructor(options = {}) {
        super({ ...options, name: ADAPTER_NAME });
        this.on('ready', this.onReady.bind(this));
        this.on('stateChange', this.onStateChange.bind(this));
        this.on('message', this.onMessage.bind(this));
        this.on('unload', this.onUnload.bind(this));
        this.deviceManagement = new DeviceManagement_1.default(this);
    }
    async onReady() {
        try {
            await this.setStateAsync('info.connection', { val: false, ack: true });
            await this.setStateAsync('info.webhookNotification', { val: '', ack: true });
            this.subscribeForeignStates('info.webhookNotification');
            if (await this.initConfig()) {
                this.log.debug(`Adapter settings successfully verified and initialized.`);
            }
            else {
                this.log.error(`Adapter settings initialization failed.  ---> Please check your adapter instance settings!`);
                return;
            }
            if (!this.config.checkKernelUpdates) {
                await this.setStateChangedAsync('info.newUpdate', { val: '', ack: true });
            }
            this.proxmoxInstances = [];
            // Cluster-Nodes → eine gemeinsame Instanz (Round-Robin Failover)
            if (this.clusterNodesList.length > 0) {
                this.proxmoxInstances.push(new proxmox_1.ProxmoxUtils(this, this.clusterNodesList, 'cluster'));
                this.log.debug(`Cluster-Instanz mit ${this.clusterNodesList.length} Node(s) erstellt`);
            }
            // Einzel-Nodes → je eine eigene Instanz (unabhängige Abfrage)
            for (const node of this.individualNodesList) {
                this.proxmoxInstances.push(new proxmox_1.ProxmoxUtils(this, [node]));
                this.log.debug(`Einzel-Instanz für ${node.realmIp}:${node.realmPort} erstellt`);
            }
            if (this.proxmoxInstances.length === 0) {
                this.log.error('Keine Proxmox-Instanzen konfiguriert. Adapter gestoppt.');
                return;
            }
            // Tickets für alle Instanzen holen – einzelne Fehler sollen nicht den Start abbrechen
            for (const inst of this.proxmoxInstances) {
                try {
                    await inst.ticket();
                }
                catch (ticketErr) {
                    this.log.warn(`Ticket für Instanz [${inst.nodeURL}] fehlgeschlagen: ${ticketErr.message} – Instanz wird im Polling-Zyklus erneut versucht`);
                }
            }
            // Primäre Instanz für Backward-Compat setzen
            this.proxmox = this.proxmoxInstances[0];
            await this.readObjects();
            await this.getNodes();
            // Deckt auch alle Buttons ab. Nicht zusätzlich einzeln abonnieren: Redis liefert je passendem
            // Muster eine Nachricht, Befehle würden doppelt ausgeführt.
            await this.subscribeStatesAsync('*');
            if (this.config.checkKernelUpdates) {
                this.scheduleKernelUpdateCheck(0);
            }
            // Nicht erst nach dem Intervall: Bis zur ersten Abfrage steht info.connection auf false.
            // Ab der zweiten Abfrage gilt das konfigurierte Intervall.
            this.sendRequest(FIRST_POLL_DELAY_MS);
        }
        catch (e) {
            const err = e;
            const reason = err?.message || String(err);
            this.log.error(`Unable to authenticate with Proxmox host. Please check your credentials. Error: ${reason}`);
            this.log.debug(`Auth error stack: ${err?.stack || 'n/a'}`);
            this.terminate(11);
        }
    }
    scheduleKernelUpdateCheck(delay) {
        this.kernelUpdateTimer = this.setTimeout(async () => {
            this.kernelUpdateTimer = undefined;
            const started = Date.now();
            try {
                await (0, updates_1.checkKernelUpdates)(this, this.proxmoxInstances);
            }
            catch (err) {
                if (err.message !== 'STOPPED') {
                    this.log.warn(`Cannot check kernel updates: ${err.message}`);
                }
            }
            finally {
                if (!this.stopping) {
                    this.scheduleKernelUpdateCheck(Math.max(0, KERNEL_UPDATE_CHECK_MS - (Date.now() - started)));
                }
            }
        }, delay);
    }
    async onStateChange(id, state) {
        if (state && !state.ack) {
            const obj = await this.getForeignObjectAsync(id);
            if (obj?.native?.type) {
                const type = obj.native.type;
                const node = obj.native.node;
                // Liegt eine Ebene tiefer als die anderen Node-Buttons, deshalb vor der Auswertung von `command`
                if (type === 'node' && id.endsWith('.updates.refresh')) {
                    const inst = this.getButtonInstance(obj.native);
                    if (inst) {
                        await (0, updates_1.refreshUpdates)(this, inst, id.slice(0, -'.updates.refresh'.length), node);
                    }
                    // Bestätigt den Befehl, wenn er fertig ist. Das Widget wartet darauf.
                    if (!this.stopping) {
                        await this.setStateAsync(id, { val: state.val, ack: true });
                    }
                    return;
                }
                let command = id.split('.')[3];
                if (this.config.newTreeStructure && type !== 'node') {
                    command = id.split('.')[4];
                }
                this.log.debug(`state changed: "${command}" type: "${type}" node: "${node}"`);
                if (type === 'lxc' || type === 'qemu') {
                    const vmid = obj.native?.vmid;
                    const action = this.getButtonAction(obj.native, command);
                    if (!action) {
                        return;
                    }
                    try {
                        const data = await action();
                        this.log.info(`${command} ${vmid}: ${JSON.stringify(data)}`);
                        this.sendRequest(10000);
                    }
                    catch (err) {
                        this.log.warn(`Unable to execute "${command}" type: "${type}" node: "${node}", vmid: "${vmid}": ${err}`);
                    }
                }
                else if (type === 'node') {
                    const action = this.getButtonAction(obj.native, command);
                    if (!action) {
                        return;
                    }
                    try {
                        const data = await action();
                        this.log.info(`${command} ${node}: ${JSON.stringify(data)}`);
                        this.sendRequest(10000);
                    }
                    catch (err) {
                        this.log.warn(`Unable to execute "${command}" type: "${type}" node: "${node}": ${err}`);
                    }
                }
            }
            else {
                if (id.includes('webhookNotification')) {
                    this.log.debug(`webhook Notif : ${String(state.val)}`);
                    let notifArray;
                    try {
                        notifArray = await this.parseNotificationInfo(state.val);
                    }
                    catch {
                        notifArray = [];
                    }
                    await this.setStateAsync('info.webhookNotificationArray', {
                        val: JSON.stringify(notifArray),
                        ack: true,
                    });
                }
            }
        }
    }
    /**
     * Ermittelt die Proxmox-Instanz, an die ein Button seinen Befehl schickt. Der Node-Name reicht dafür
     * nicht, Einzel-Hosts können gleich heißen. Buttons älterer Versionen haben noch kein `host`.
     *
     * @param native - `native` des Button-Objekts
     */
    getButtonInstance(native) {
        return (this.proxmoxInstances.find(inst => native.host !== undefined && inst.hostId === native.host) ??
            this.nodeInstanceMap[native.node] ??
            this.proxmox);
    }
    /**
     * Die Adresse, unter der ein Node erreichbar ist. Eine Cluster-Instanz gilt für mehrere Nodes, sie hat
     * deshalb keine Adresse für einen einzelnen.
     *
     * @param native - `native` des Button-Objekts
     * @returns die Adresse, oder `undefined` bei einem Cluster
     */
    getHostAddress(native) {
        const inst = this.getButtonInstance(native);
        return inst && inst.hostId !== 'cluster' ? inst.address : undefined;
    }
    /**
     * Liefert den Befehl eines Buttons. Ihn nutzen die Button-States und der Device Manager.
     *
     * @param native - `native` des Button-Objekts
     * @param command - Name des Buttons
     * @returns der Befehl, oder `undefined` wenn es ihn für diesen Typ nicht gibt
     */
    getButtonAction(native, command) {
        const inst = this.getButtonInstance(native);
        const node = native.node;
        const type = native.type;
        const vmid = native.vmid;
        const actions = type === 'lxc' || type === 'qemu'
            ? {
                start: () => inst?.qemuStart(node, type, vmid),
                stop: () => inst?.qemuStop(node, type, vmid),
                reset: () => inst?.qemuReset(node, type, vmid),
                resume: () => inst?.qemuResume(node, type, vmid),
                shutdown: () => inst?.qemuShutdown(node, type, vmid),
                suspend: () => inst?.qemuSuspend(node, type, vmid),
                reboot: () => inst?.qemuReboot(node, type, vmid),
            }
            : type === 'node'
                ? {
                    shutdown: () => inst?.nodeShutdown(node),
                    reboot: () => inst?.nodeReboot(node),
                }
                : {};
        return actions[command];
    }
    /**
     * Merkt sich, welche Objekt-IDs eine Instanz belegen würde, damit getHostSuffix() Kollisionen erkennt.
     * Mit nur einer Instanz gibt es keine, dann entfällt auch die Abfrage. Antwortet die Instanz nicht,
     * bleibt der letzte bekannte Stand.
     *
     * @param inst - die Proxmox-Instanz
     * @param nodes - ihre Nodes
     */
    async registerInstanceIds(inst, nodes) {
        if (this.proxmoxInstances.length < 2) {
            return;
        }
        try {
            const resources = await inst.getClusterResources();
            this.instanceIds.set(inst, new Set([
                ...nodes.map(node => `node_${this.prepareNameForId(node.node)}`),
                ..._vms.getInstanceResourceIds(this, resources, inst),
            ]));
        }
        catch (err) {
            if (err.message === 'STOPPED') {
                throw err;
            }
            this.log.debug(`registerInstanceIds [${inst.nodeURL}]: ${err.message}`);
        }
    }
    sendRequest(nextRunTimeout) {
        if (this.requestInterval) {
            this.clearTimeout(this.requestInterval);
            this.requestInterval = null;
        }
        const delay = nextRunTimeout ?? this.config.requestInterval * 1000;
        this.requestInterval = this.setTimeout(async () => {
            this.requestInterval = null;
            if (this.proxmoxInstances.length === 0) {
                this.log.warn('sendRequest: Keine Proxmox-Instanzen vorhanden – warte auf nächsten Zyklus');
                if (!this.stopping) {
                    this.sendRequest();
                }
                return;
            }
            this.log.debug('sendRequest interval started');
            await this.setStateAsync('info.lastUpdate', { val: Date.now(), ack: true });
            let anySuccess = false;
            for (const inst of this.proxmoxInstances) {
                inst.resetResponseCache();
                // this.proxmox zeigt auf die aktuell verarbeitete Instanz –
                // alle lib-Funktionen (createNodes, setMachines, …) nutzen this.proxmox
                this.proxmox = inst;
                try {
                    const nodes = await inst.getNodes();
                    this.log.debug(`Nodes [${inst.nodeURL}]: ${JSON.stringify(nodes)}`);
                    // Node→Instanz-Mapping aktualisieren (für onStateChange)
                    for (const n of nodes) {
                        this.nodeInstanceMap[n.node] = inst;
                    }
                    await this.registerInstanceIds(inst, nodes);
                    const checkUpdates = this.isUpdateCheckDue(inst);
                    await this.setNodes(nodes, checkUpdates);
                    if (checkUpdates) {
                        this.lastUpdateCheck.set(inst, Date.now());
                    }
                    if (this.config.requestCephInformation) {
                        await this.setCeph();
                    }
                    if (this.config.requestHAInformation) {
                        await this.setHA();
                    }
                    await this.setMachines();
                    anySuccess = true;
                }
                catch (err) {
                    if (err.message !== 'STOPPED') {
                        this.log.warn(`Cannot send request [${inst.nodeURL}]: ${err}`);
                    }
                }
            }
            await this.setStateChangedAsync('info.connection', { val: anySuccess, ack: true });
            // Collect connected node info as "ip:port" strings from the currently active nodeURL
            const nodeAddresses = [];
            for (const inst of this.proxmoxInstances) {
                if (inst?.nodeURL) {
                    // nodeURL format: https://{ip}:{port}/api2/json
                    const hostPort = inst.nodeURL.replace(/^https?:\/\//, '').replace(/\/.*$/, '');
                    nodeAddresses.push(hostPort);
                }
            }
            await this.setStateAsync('info.node', { val: nodeAddresses.join(', '), ack: true });
            if (!anySuccess) {
                this.log.warn('Alle Proxmox-Instanzen nicht erreichbar');
            }
            // Schedule next run – nur wenn Adapter noch läuft
            if (!this.stopping) {
                this.sendRequest();
            }
        }, delay);
    }
    /**
     * Die verfügbaren Updates werden nicht in jeder Abfrage gelesen, sondern alle `updateCheckInterval`
     * Minuten. Die erste Abfrage nach dem Start liest sie immer.
     *
     * @param inst - die Proxmox-Instanz
     */
    isUpdateCheckDue(inst) {
        if (!this.config.requestUpdateInformation) {
            return false;
        }
        const last = this.lastUpdateCheck.get(inst);
        return last === undefined || Date.now() - last >= this.config.updateCheckInterval * 60000;
    }
    async getNodes() {
        // Vor dem Anlegen festhalten: Was dabei neu entsteht, ist nicht veraltet
        const existingIds = Object.keys(this.objects)
            .map(id => this.removeNamespace(id))
            .filter(id => /^(node_|(lxc|qemu|storage)[._])/.test(id));
        const keepIds = new Set();
        let complete = true;
        // Vor dem Anlegen: Die IDs hängen davon ab, was die anderen Instanzen melden
        if (this.proxmoxInstances.length > 1) {
            for (const inst of this.proxmoxInstances) {
                try {
                    await this.registerInstanceIds(inst, await inst.getNodes());
                }
                catch (e) {
                    if (e.message === 'STOPPED') {
                        return;
                    }
                    // Der Fehler wird unten bei createNodes gemeldet
                }
            }
        }
        for (const inst of this.proxmoxInstances) {
            this.proxmox = inst;
            try {
                const nodes = await inst.getNodes();
                this.log.debug(`Nodes [${inst.nodeURL}]: ${JSON.stringify(nodes)}`);
                // Node→Instanz-Mapping aufbauen
                for (const n of nodes) {
                    this.nodeInstanceMap[n.node] = inst;
                }
                const keep = await this.createNodes(nodes);
                if (keep) {
                    keep.forEach(id => keepIds.add(id));
                }
                else {
                    complete = false;
                }
            }
            catch (e) {
                if (e.message === 'STOPPED') {
                    return; // Adapter wird beendet – kein Logging nötig
                }
                complete = false;
                this.log.error(`Could not create nodes [${inst.nodeURL}], please restart adapter: ${e.message}`);
            }
        }
        // Erst hier löschen: Eine einzelne Instanz kennt die Objekte der anderen nicht. Fehlt die Antwort
        // einer Instanz, ist unbekannt, was zu ihr gehört, und ein kurzer Ausfall würde Objekte löschen.
        if (!complete) {
            this.log.info('Not all Proxmox instances answered, old objects are not removed during this start');
            return;
        }
        for (const id of existingIds) {
            if (!keepIds.has(id)) {
                try {
                    await this.delObjectAsync(id, { recursive: true });
                    delete this.objects[`${this.namespace}.${id}`];
                    this.log.info(`Deleted old object "${id}"`);
                }
                catch (e) {
                    this.log.warn(`Could not delete old object "${id}": ${e.message}`);
                }
            }
        }
    }
    /**
     * Reads all channel objects and saves them in RAM
     */
    async readObjects() {
        try {
            this.objects = await this.getForeignObjectsAsync(`${this.namespace}.*`, 'channel');
            this.log.debug(`[readObjects] reading objects: ${JSON.stringify(this.objects)}`);
        }
        catch (err) {
            this.log.error(err);
        }
    }
    /**
     * Create state object if non existing and set states
     *
     * @param sid - state id w/o name
     * @param name - name of the state
     * @param type - e.g., time
     * @param val - state val
     */
    async createCustomState(sid, name, type, val) {
        const typeMap = {
            time: { type: 'number', unit: 'sec.' },
            size: { type: 'number', unit: 'MiB' },
            sizeb: { type: 'number', unit: 'byte' },
            level: { type: 'number', unit: '%' },
            default_num: { type: 'number' },
            text: { type: 'string' },
        };
        const common = typeMap[type];
        if (!common) {
            this.log.warn(`createCustomState: unknown type "${type}" for state "${name}"`);
            return;
        }
        await this.setObjectNotExistsAsync(`${sid}.${name}`, {
            type: 'state',
            common: {
                name,
                role: 'value',
                write: false,
                read: true,
                ...common,
            },
            native: {},
        });
        await this.setStateChangedAsync(`${sid}.${name}`, { val, ack: true });
    }
    // eslint-disable-next-line @typescript-eslint/require-await -- Fehler landen als Rejection im catch von onStateChange
    async parseNotificationInfo(info) {
        if (typeof info !== 'string') {
            return {
                severity: null,
                title: null,
                message: null,
                timestamp: null,
            };
        }
        // Ersten und letzten Trenner gezielt finden
        const firstSep = info.indexOf('***');
        const lastSep = info.lastIndexOf('***');
        if (firstSep === -1 || lastSep === firstSep) {
            // Ungültiges / unbekanntes Format
            return {
                severity: null,
                title: null,
                message: info.trim(),
                timestamp: null,
            };
        }
        const severity = info.slice(0, firstSep).trim();
        const restAfterSeverity = info.slice(firstSep + 3);
        const secondSep = restAfterSeverity.indexOf('***');
        if (secondSep === -1) {
            return {
                severity,
                title: null,
                message: restAfterSeverity.trim(),
                timestamp: null,
            };
        }
        const title = restAfterSeverity.slice(0, secondSep).trim();
        const messageAndTs = restAfterSeverity.slice(secondSep + 3);
        const message = messageAndTs
            .slice(0, lastSep - firstSep - secondSep - 6)
            .replace(/\r/g, '')
            .trim();
        const tsRaw = info.slice(lastSep + 3).trim();
        const timestamp = /^\d+$/.test(tsRaw) ? Number(tsRaw) : null;
        return {
            severity,
            title,
            message: message || null,
            timestamp,
        };
    }
    /**
     * Returns a translated string based on ioBroker system language.
     * Falls back to English if the language is not supported.
     *
     * @param texts - Object with language codes as keys
     */
    async _t(texts) {
        if (!this._systemLang) {
            try {
                const sysConfig = await this.getForeignObjectAsync('system.config');
                this._systemLang = sysConfig?.common?.language || 'en';
            }
            catch {
                this._systemLang = 'en';
            }
        }
        return texts[this._systemLang] || texts.en;
    }
    async initConfig() {
        if (this.config.tableDevices.length < 1) {
            return false;
        }
        if (this.config.requestInterval < 5) {
            this.log.info('Intervall configured < 5s, setting to 5s');
            this.config.requestInterval = 5;
        }
        if (this.config.requestUpdateInformation && !(this.config.updateCheckInterval >= MIN_UPDATE_CHECK_MINUTES)) {
            this.log.info(`Update check interval configured < ${MIN_UPDATE_CHECK_MINUTES} min, setting to ${MIN_UPDATE_CHECK_MINUTES} min`);
            this.config.updateCheckInterval = MIN_UPDATE_CHECK_MINUTES;
        }
        this.clusterNodesList = [];
        this.individualNodesList = [];
        for (const nodeDevice of this.config.tableDevices) {
            if (!nodeDevice.enabled) {
                continue;
            }
            const obj = {
                realmIp: nodeDevice.realmIp,
                realmPort: nodeDevice.realmPort,
                realmUser: nodeDevice.realmUser,
                realmPassword: nodeDevice.realmPassword,
                realm: nodeDevice.realm,
                authType: nodeDevice.authType || 'password',
                realmTokenId: nodeDevice.realmTokenId || '',
                realmTokenSecret: nodeDevice.realmTokenSecret || '',
            };
            if (nodeDevice.clusterNode) {
                this.clusterNodesList.push(obj);
            }
            else {
                this.individualNodesList.push(obj);
            }
        }
        this.log.debug(`initConfig: ${this.clusterNodesList.length} Cluster-Node(s), ` +
            `${this.individualNodesList.length} Einzel-Node(s)`);
        // ── Warnung bei wahrscheinlich falsch konfiguriertem Cluster ──────
        if (this.individualNodesList.length > 1) {
            this.log.warn(await this._t(translations.warnIndividualNodes(this.individualNodesList.length)));
        }
        if (this.clusterNodesList.length === 1) {
            this.log.warn(await this._t(translations.warnSingleClusterNode()));
        }
        // Backward-Compat: nodesList enthält alle aktivierten Nodes
        this.nodesList = [...this.clusterNodesList, ...this.individualNodesList];
        return this.nodesList.length > 0;
    }
    async onMessage(msg) {
        if (!msg || !msg.command) {
            return;
        }
        // the drop-down lists of the devices widgets (selectSendTo)
        if (msg.command === 'getMachines' || msg.command === 'getNodes') {
            if (msg.callback) {
                let list = [];
                try {
                    list = await (0, widgets_1.getChannelOptions)(this, msg.command === 'getNodes' ? widgets_1.NODE_CHANNEL_TYPES : widgets_1.MACHINE_CHANNEL_TYPES);
                }
                catch (err) {
                    this.log.warn(`Cannot read the list for ${msg.command}: ${err.message}`);
                }
                this.sendTo(msg.from, msg.command, list, msg.callback);
            }
            return;
        }
        if (msg.command === 'cleanup') {
            this.log.info('Smart-Cleanup gestartet: Verwaiste VM/LXC-Datenpunkte werden ermittelt...');
            try {
                if (!this.proxmoxInstances || this.proxmoxInstances.length === 0) {
                    throw new Error('Proxmox-Verbindung nicht initialisiert. Bitte Adapter neu starten.');
                }
                // Aktuelle Ressourcen von ALLEN Proxmox-Instanzen holen
                let resources = [];
                const idNames = new Map();
                for (const inst of this.proxmoxInstances) {
                    try {
                        const r = await inst.getClusterResources();
                        resources = resources.concat(r);
                        // Je Instanz ermitteln, genau wie createVM() und setMachines()
                        for (const [res, name] of _vms.getMachineIdNames(this, r, inst)) {
                            idNames.set(res, name);
                        }
                    }
                    catch (instErr) {
                        this.log.warn(`Smart-Cleanup: Instanz [${inst.nodeURL}] nicht erreichbar – wird übersprungen: ${instErr.message}`);
                    }
                }
                if (resources.length === 0) {
                    throw new Error('Keine Ressourcen von Proxmox erhalten. Sind alle Instanzen erreichbar?');
                }
                // Set der aktuell vorhandenen VM/LXC-Namen aufbauen (Duplikate via Set vermeiden)
                const activeNames = new Set();
                for (const res of resources) {
                    if (res.type === 'qemu' || res.type === 'lxc') {
                        const resName = idNames.get(res) ?? this.prepareNameForId(res.name);
                        if (this.config.newTreeStructure) {
                            activeNames.add(`${res.type}.${resName}`);
                        }
                        else {
                            activeNames.add(`${res.type}_${resName}`);
                        }
                    }
                }
                this.log.debug(`Smart-Cleanup: ${activeNames.size} aktive VMs/LXC in Proxmox gefunden: ${JSON.stringify([...activeNames])}`);
                // Alle ioBroker-Channel-Objekte des Adapters lesen
                const allChannels = await this.getForeignObjectsAsync(`${this.namespace}.*`, 'channel');
                const toDelete = [];
                for (const fullId of Object.keys(allChannels)) {
                    const obj = allChannels[fullId];
                    const native = obj?.native;
                    // Nur qemu/lxc Channel-Objekte prüfen (keine storage/node/ceph/ha)
                    if (!native || (native.type !== 'qemu' && native.type !== 'lxc')) {
                        continue;
                    }
                    // Relativer Pfad ohne Namespace + führenden Punkt
                    const relId = fullId.replace(`${this.namespace}.`, '');
                    // Prüfen ob diese Maschine noch in Proxmox existiert
                    // relId ist z.B. "qemu.myvm" oder "qemu_myvm"
                    const stillActive = [...activeNames].some(name => relId === name || relId.startsWith(`${name}.`) || relId.startsWith(`${name}/`));
                    if (!stillActive) {
                        toDelete.push(fullId);
                        this.log.debug(`Smart-Cleanup: Markiert für Löschung: "${fullId}" (relId="${relId}")`);
                    }
                }
                this.log.info(`Smart-Cleanup: ${toDelete.length} verwaiste Channel(s) gefunden`);
                // Verwaiste Channels rekursiv löschen
                let deleted = 0;
                for (const id of toDelete) {
                    const relId = id.replace(`${this.namespace}.`, '');
                    try {
                        await this.delObjectAsync(relId, { recursive: true });
                        delete this.objects[id];
                        deleted++;
                        this.log.info(`Smart-Cleanup: Gelöscht → "${id}"`);
                    }
                    catch (delErr) {
                        this.log.warn(`Smart-Cleanup: Fehler beim Löschen von "${id}": ${delErr.message}`);
                    }
                }
                const resultMsg = deleted > 0
                    ? `${deleted} verwaiste VM/LXC-Datenpunkte erfolgreich gelöscht.`
                    : 'Keine verwaisten Datenpunkte gefunden – alles aktuell.';
                this.log.info(`Smart-Cleanup abgeschlossen: ${resultMsg}`);
                if (msg.callback) {
                    this.sendTo(msg.from, msg.command, { result: 'ok', deleted, message: resultMsg }, msg.callback);
                }
                // Kleines Delay, damit die sendTo-Antwort vor dem Neustart übertragen wird
                if (deleted > 0) {
                    this.setTimeout(() => this.restart(), 1500);
                }
            }
            catch (err) {
                this.log.error(`Smart-Cleanup fehlgeschlagen: ${err.message}`);
                if (msg.callback) {
                    this.sendTo(msg.from, msg.command, { result: 'error', error: err.message }, msg.callback);
                }
            }
        }
    }
    onUnload(callback) {
        try {
            this.stopping = true;
            for (const inst of this.proxmoxInstances) {
                inst.stop();
            }
            if (this.requestInterval) {
                this.log.debug('clearing request timeout');
                this.clearTimeout(this.requestInterval);
                this.requestInterval = null;
            }
            if (this.kernelUpdateTimer !== undefined) {
                this.clearTimeout(this.kernelUpdateTimer);
                this.kernelUpdateTimer = undefined;
            }
            // Alle VM/LXC-available auf false und connection auf false setzen
            const statePromises = [];
            statePromises.push(this.setStateAsync('info.connection', { val: false, ack: true }).catch(() => { }));
            for (const fullId of Object.keys(this.objects)) {
                const obj = this.objects[fullId];
                const type = obj?.native?.type;
                if (type === 'qemu' || type === 'lxc') {
                    const relId = fullId.replace(`${this.namespace}.`, '');
                    statePromises.push(this.setStateAsync(`${relId}.available`, { val: false, ack: true }).catch(() => { }));
                }
            }
            void Promise.all(statePromises)
                .catch(() => { })
                .finally(() => callback());
        }
        catch {
            callback();
        }
    }
}
if (require.main !== module) {
    // Export the constructor in compact mode
    module.exports = (options) => new Proxmox(options);
}
else {
    // otherwise start the instance directly
    (() => new Proxmox())();
}
//# sourceMappingURL=main.js.map