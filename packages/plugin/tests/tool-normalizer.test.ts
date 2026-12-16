import { describe, expect, it } from 'vitest'
import { normalizeAcpLiveToolUpdate, normalizeAcpToolCall, normalizeAcpToolResult } from '../src/acp/tool-normalizer.js'

describe('ACP canonical tool normalizer', () => {
  it('normalizes Antigravity history tool names, PascalCase args, and strips result boilerplate', () => {
    const cmd = normalizeAcpToolCall('run_command', {
      CommandLine: '"ls -la /mnt/cache/src"',
      toolSummary: '"List src"',
    })
    expect(cmd.name).toBe('bash')
    expect(cmd.args).toEqual({ command: 'ls -la /mnt/cache/src', description: 'List src' })

    const cmdRes = normalizeAcpToolResult(
      cmd.name,
      cmd.args,
      'Created At: 2026-11-25T08:00:00Z\nCompleted At: 2026-11-25T08:00:01Z\nCommand exited with code 0.\n\nCommand output:\nhello\n',
      false,
    )
    expect(cmdRes.text).toBe('hello')
    expect(cmdRes.isError).toBe(false)

    const failedCmdRes = normalizeAcpToolResult(
      'bash',
      { command: 'false' },
      'Command exited with code 1.\n\nCommand output:\n',
      true,
    )
    expect(failedCmdRes.text).toBe('\n[exit code: 1]')
    expect(failedCmdRes.isError).toBe(false)

    const noDescBash = normalizeAcpToolCall('Bash', { command: 'git status' })
    expect(noDescBash.args).toEqual({ command: 'git status', description: 'git status' })

    const read = normalizeAcpToolCall('read_file', {
      Path: '"../../mnt/cache/src/hapi-dsh/package.json"',
      StartLine: 10,
      EndLine: 29,
    })
    expect(read.name).toBe('read')
    expect(read.args).toEqual({ file_path: '/mnt/cache/src/hapi-dsh/package.json', offset: 10, limit: 20 })

    const readRes = normalizeAcpToolResult(
      read.name,
      read.args,
      'Created At: 2026-11-25T08:00:00Z\nCompleted At: 2026-11-25T08:00:01Z\nShowing lines 10-11 of 50\n10: const a = 1;\n11: const b = 2;\n',
      false,
    )
    expect(readRes.text).toBe('10: const a = 1;\n11: const b = 2;\n')

    const edit = normalizeAcpToolCall('edit_file', {
      Path: '/mnt/cache/src/a.ts',
      Target: 'const a = 1',
      Replacement: 'const a = 2',
    })
    expect(edit.name).toBe('edit')
    expect(edit.args).toEqual({ file_path: '/mnt/cache/src/a.ts', old_string: 'const a = 1', new_string: 'const a = 2' })
    const editRes = normalizeAcpToolResult(edit.name, edit.args, 'Made 1 replacement', false)
    expect(editRes.meta).toEqual({
      path: '/mnt/cache/src/a.ts',
      diffs: [{ path: '/mnt/cache/src/a.ts', oldText: 'const a = 1', newText: 'const a = 2' }],
    })

    const img = normalizeAcpToolCall('read_file', { Path: '/mnt/cache/shot.png' })
    expect(img.name).toBe('read_image')
  })

  it('normalizes live ACP tool_call updates so raw command/file titles never become tool names', () => {
    const liveBash = normalizeAcpLiveToolUpdate({
      kind: 'execute',
      title: 'ls /mnt/cache/src/dsh-Go/app/lib/ui/chat/',
      rawInput: { CommandLine: 'ls /mnt/cache/src/dsh-Go/app/lib/ui/chat/' },
    })
    expect(liveBash.name).toBe('bash')
    expect(liveBash.args.command).toBe('ls /mnt/cache/src/dsh-Go/app/lib/ui/chat/')

    const liveNoKind = normalizeAcpLiveToolUpdate({
      title: 'grep -rn foo /mnt/cache/src',
    })
    expect(liveNoKind.name).toBe('bash')
    expect(liveNoKind.args.command).toBe('grep -rn foo /mnt/cache/src')

    const liveFile = normalizeAcpLiveToolUpdate({
      title: 'File ../../mnt/cache/src/hapi-dsh/src/client/agent-functions.ts',
    })
    expect(liveFile.name).toBe('read')
    expect(liveFile.args.file_path).toBe('/mnt/cache/src/hapi-dsh/src/client/agent-functions.ts')
  })

  it('normalizes Claude Code PascalCase tools to DSH lowercase canonical tools', () => {
    expect(normalizeAcpToolCall('Bash', { command: 'git status' })).toMatchObject({ name: 'bash', args: { command: 'git status' } })
    expect(normalizeAcpToolCall('Read', { file_path: '/a.ts' })).toMatchObject({ name: 'read', args: { file_path: '/a.ts' } })
    expect(normalizeAcpToolCall('Grep', { pattern: 'foo', path: '/src' })).toMatchObject({ name: 'grep', args: { pattern: 'foo', path: '/src' } })
    expect(normalizeAcpToolCall('Glob', { pattern: '**/*.ts' })).toMatchObject({ name: 'glob', args: { pattern: '**/*.ts' } })
    expect(normalizeAcpToolCall('WebSearch', { query: 'dsh' })).toMatchObject({ name: 'web_search', args: { query: 'dsh', queries: ['dsh'] } })
    expect(normalizeAcpToolCall('TodoWrite', { todos: [{ content: 'fix', status: 'in_progress' }] })).toMatchObject({ name: 'todo_write' })
  })
})
