import type { ChildProcess } from 'node:child_process'

/** A successful signal send does not indicate that the process exited. */
export function terminateProcess(child: ChildProcess, signal: NodeJS.Signals = 'SIGTERM'): void {
  if (child.exitCode != null || child.signalCode != null) return
  const force = setTimeout(() => {
    if (child.exitCode == null && child.signalCode == null) child.kill('SIGKILL')
  }, 1000)
  force.unref()
  child.once('close', () => clearTimeout(force))
  child.once('exit', () => clearTimeout(force))
  child.kill(signal)
}
