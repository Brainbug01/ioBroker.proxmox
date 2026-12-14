"use strict";
/**
 * The machines and nodes of this instance for the drop-down lists of the devices widgets (`selectSendTo` with the
 * commands `getMachines` and `getNodes`, see `src-devices`).
 */
Object.defineProperty(exports, "__esModule", { value: true });
exports.NODE_CHANNEL_TYPES = exports.MACHINE_CHANNEL_TYPES = void 0;
exports.getChannelOptions = getChannelOptions;
/** `native.type` of the channels of VMs and containers */
exports.MACHINE_CHANNEL_TYPES = ['qemu', 'lxc'];
/** `native.type` of the channels of nodes */
exports.NODE_CHANNEL_TYPES = ['node'];
/** Name of a type in the list */
const TYPE_NAMES = { qemu: 'QEMU', lxc: 'LXC', node: 'Node' };
/**
 * @param name `common.name` of a channel
 * @returns the name as text
 */
function getName(name) {
    if (name && typeof name === 'object') {
        return name.en || Object.values(name).find(Boolean) || '';
    }
    return name || '';
}
/**
 * The channels of this instance with one of the types, sorted by name
 *
 * @param adapter the adapter
 * @param types the `native.type` of the channels to list
 */
async function getChannelOptions(adapter, types) {
    const channels = (await adapter.getForeignObjectsAsync(`${adapter.namespace}.*`, 'channel')) || {};
    const options = [];
    for (const [id, obj] of Object.entries(channels)) {
        const type = obj?.native?.type;
        if (obj?.type !== 'channel' || typeof type !== 'string' || !types.includes(type)) {
            continue;
        }
        const relativeId = id.slice(adapter.namespace.length + 1);
        options.push({
            value: id,
            label: getName(obj.common?.name) || relativeId,
            // the ID tells apart machines of the same name, and nodes of several hosts
            description: { en: `${TYPE_NAMES[type] || type} · ${relativeId}` },
            noTranslation: true,
        });
    }
    return options.sort((a, b) => a.label.localeCompare(b.label) || a.value.localeCompare(b.value));
}
//# sourceMappingURL=widgets.js.map