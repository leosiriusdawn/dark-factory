// Worker entry: polls this process's RSS + swap and SIGKILLs the process once
// that passes workerData.ceilingKib.
import fs from 'node:fs';
import { workerData } from 'node:worker_threads';

const STATUS_PATH = '/proc/self/status';
const { ceilingKib, pollMs, envName, hint } = workerData;

function statusKib(status, field) {
  const match = status.match(new RegExp(`^${field}:\\s+(\\d+) kB$`, 'm'));
  if (match === null) throw new Error(`memory watchdog: ${STATUS_PATH} has no ${field} line`);
  return Number(match[1]);
}

function heldKib() {
  const status = fs.readFileSync(STATUS_PATH, 'utf8');
  return statusKib(status, 'VmRSS') + statusKib(status, 'VmSwap');
}

const mib = (kib) => Math.round(kib / 1024);

setInterval(() => {
  const held = heldKib();
  if (held <= ceilingKib) return;
  // The main thread may be blocked, and this worker's process.stderr is
  // forwarded through it, so write straight to fd 2. The kill sits in
  // `finally`, so a write that throws (EPIPE, EAGAIN, EBADF) cannot skip it.
  const line =
    `memory watchdog: pid ${process.pid} holds ${mib(held)} MiB (RSS + swap), past its ${mib(ceilingKib)} MiB ` +
    `ceiling (${envName}); SIGKILLing it. ${hint}\n`;
  try {
    fs.writeSync(2, line);
  } finally {
    process.kill(process.pid, 'SIGKILL');
  }
}, pollMs);
