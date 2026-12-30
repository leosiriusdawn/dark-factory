/* tasks_wire.js — the inverse of
   dashboard/src/dashboard/data/tasks_wire.py::snapshot_entry: it turns each
   compact TASKS_SNAPSHOT entry of /api/v2/dashboard/tasks back into the full
   rows every task reader expects. data.js applies it when TASKS_SNAPSHOT
   lands, so window.DF_DATA.TASKS_SNAPSHOT never holds the compact form.

   Exports: window.DF_TASKS_WIRE = { expandTasksSnapshot }
*/

function tasksWireIsTable(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

// Every row a default fills shares that default's containers, so they are
// frozen: one row can never write through to another.
function tasksWireFrozenCopy(value) {
  if (value === null || typeof value !== 'object') return value
  const copy = Array.isArray(value)
    ? value.map(tasksWireFrozenCopy)
    : Object.fromEntries(Object.entries(value).map(([k, v]) => [k, tasksWireFrozenCopy(v)]))
  return Object.freeze(copy)
}

function tasksWireExpandEntry(project, entry) {
  if (!tasksWireIsTable(entry) || !tasksWireIsTable(entry.rows) || !Array.isArray(entry.rows.value)) {
    return entry
  }
  const { row_defaults: rowDefaults, ...rest } = entry
  if (!tasksWireIsTable(rowDefaults)) {
    throw new Error(`tasks wire: project ${JSON.stringify(project)} has a row list but no row_defaults object`)
  }
  const defaults = tasksWireFrozenCopy(rowDefaults)
  const value = entry.rows.value.map((row) => ({ ...defaults, ...row }))
  return { ...rest, rows: { ...entry.rows, value } }
}

function expandTasksSnapshot(snapshot) {
  if (!tasksWireIsTable(snapshot)) throw new Error('tasks wire: TASKS_SNAPSHOT is not an object')
  return Object.fromEntries(
    Object.entries(snapshot).map(([project, entry]) => [project, tasksWireExpandEntry(project, entry)]),
  )
}

const TASKS_WIRE_API = { expandTasksSnapshot }

if (typeof module !== 'undefined' && module.exports) {
  module.exports = TASKS_WIRE_API
}
if (typeof window !== 'undefined') {
  window.DF_TASKS_WIRE = TASKS_WIRE_API
}
