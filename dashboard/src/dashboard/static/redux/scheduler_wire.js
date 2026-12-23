/* scheduler_wire.js — the inverse of
   dashboard/src/dashboard/data/scheduler_wire.py::compact_scheduler: it turns
   /api/v2/dashboard/scheduler's compact SCHEDULER back into the rows, modules
   and pins every scheduler reader expects. data.js applies it when SCHEDULER
   lands, so window.DF_DATA.SCHEDULER never holds the compact form.

   Exports: window.DF_SCHEDULER_WIRE = { expandSchedulerWire }
*/

function schedulerWireList(wire, key) {
  const list = wire[key]
  if (!Array.isArray(list)) throw new Error(`scheduler wire: ${key} is not an array`)
  return list
}

function schedulerWireTable(wire, key) {
  const table = wire[key]
  if (table === null || typeof table !== 'object' || Array.isArray(table)) {
    throw new Error(`scheduler wire: ${key} is not an object`)
  }
  return table
}

// Every entry a default fills shares that default's containers, so they are
// frozen: one entry can never write through to another.
function schedulerWireFrozenCopy(value) {
  if (value === null || typeof value !== 'object') return value
  const copy = Array.isArray(value)
    ? value.map(schedulerWireFrozenCopy)
    : Object.fromEntries(Object.entries(value).map(([k, v]) => [k, schedulerWireFrozenCopy(v)]))
  return Object.freeze(copy)
}

function expandSchedulerWire(wire) {
  const paths = schedulerWireList(wire, 'paths')
  const projectRoots = schedulerWireTable(wire, 'project_roots')
  const { lock_ix: defaultLockIx, ...rowDefaults } = schedulerWireFrozenCopy(schedulerWireTable(wire, 'row_defaults'))
  const moduleDefaults = schedulerWireFrozenCopy(schedulerWireTable(wire, 'module_defaults'))

  const pathAt = (index) => {
    if (!Number.isInteger(index) || index < 0 || index >= paths.length) {
      throw new Error(`scheduler wire: path index ${index} is outside paths (length ${paths.length})`)
    }
    return paths[index]
  }
  const rootOf = (project) => {
    if (!Object.prototype.hasOwnProperty.call(projectRoots, project)) {
      throw new Error(`scheduler wire: project ${JSON.stringify(project)} has no project_roots entry`)
    }
    return projectRoots[project]
  }
  const lockSetOf = (row, lockIx) => {
    if (!Array.isArray(lockIx)) {
      throw new Error(
        `scheduler wire: row ${JSON.stringify(row.project)}/${JSON.stringify(row.task_id)}`
        + ` has lock_ix ${JSON.stringify(lockIx)}, not an array`,
      )
    }
    return lockIx.map(pathAt)
  }

  const modules = schedulerWireList(wire, 'modules').map(({ path_ix: pathIx, ...own }) => ({
    ...moduleDefaults, ...own, path: pathAt(pathIx),
  }))
  const rows = schedulerWireList(wire, 'rows').map((row) => {
    const { lock_ix: lockIx = defaultLockIx, ...own } = row
    return { ...rowDefaults, ...own, lock_set: lockSetOf(row, lockIx), project_root: rootOf(row.project) }
  })
  const pinQueue = schedulerWireList(wire, 'pin_queue').map((pin) => ({
    ...pin, project_root: rootOf(pin.project),
  }))

  const {
    paths: _paths, project_roots: _roots, row_defaults: _rowDefaults, module_defaults: _moduleDefaults,
    ...rest
  } = wire
  return { ...rest, rows, modules, pin_queue: pinQueue }
}

const SCHEDULER_WIRE_API = { expandSchedulerWire }

if (typeof module !== 'undefined' && module.exports) {
  module.exports = SCHEDULER_WIRE_API
}
if (typeof window !== 'undefined') {
  window.DF_SCHEDULER_WIRE = SCHEDULER_WIRE_API
}
