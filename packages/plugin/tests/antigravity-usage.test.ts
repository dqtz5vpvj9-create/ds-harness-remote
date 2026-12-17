import { beforeEach, describe, expect, it, vi } from 'vitest'
import type { AgyAccounts } from '../src/acp/adapters/antigravity/accounts.js'
import { listedAgyUsage, parseAgyUsage, readAgyUsage, resetAgyUsageCache } from '../src/acp/adapters/antigravity/usage.js'

const SAMPLE_OUTPUT = JSON.stringify({
  conversation_id: '',
  status: 'SUCCESS',
  response: 'Gemini Models\tWeekly Limit Remaining\t0%\t2026-12-13T00:04:48Z\n',
  command: {
    name: 'usage',
    data: {
      description: 'Within each group, models share a weekly limit and a 5-hour limit.',
      groups: [
        {
          name: 'Gemini Models',
          description: 'Models within this group: Gemini 4 Neon, Gemini 4 Carbon, Gemini 4 Hydrogen',
          buckets: [
            {
              id: 'gemini-weekly',
              name: 'Weekly Limit Remaining',
              description: 'You have used some of your weekly limit.',
              window: 'weekly',
              remaining_fraction: 0.00398,
              reset_time: '2026-12-13T00:04:48Z',
            },
            {
              id: 'gemini-5h',
              name: 'Five Hour Limit Remaining',
              window: '5h',
              remaining_fraction: 0.99994,
              reset_time: '2026-12-09T18:17:02Z',
            },
          ],
        },
        {
          name: 'Claude and GPT models',
          buckets: [
            { id: '3p-weekly', name: 'Weekly Limit Remaining', window: 'weekly', remaining_fraction: 1 },
            { id: '3p-5h', name: 'Five Hour Limit Remaining', window: '5h', remaining_fraction: 0.42 },
          ],
        },
      ],
    },
  },
})

describe('antigravity account usage (`agy usage --json`)', () => {
  beforeEach(() => resetAgyUsageCache())

  it('parses grouped 5h and weekly quota buckets with normalized fractions and reset times', () => {
    const parsed = parseAgyUsage(SAMPLE_OUTPUT, '2026-12-09T13:20:00Z')
    expect(parsed.provider).toBe('antigravity')
    expect(parsed.fetchedAt).toBe('2026-12-09T13:20:00Z')
    expect(parsed.groups).toHaveLength(2)
    expect(parsed.groups[0]).toMatchObject({
      name: 'Gemini Models',
      buckets: [
        { id: 'gemini-weekly', window: 'weekly', remainingFraction: 0.00398, usedPercent: 99.6, resetTime: '2026-12-13T00:04:48Z' },
        { id: 'gemini-5h', window: '5h', remainingFraction: 0.99994, usedPercent: 0, resetTime: '2026-12-09T18:17:02Z' },
      ],
    })
    expect(parsed.groups[1]!.buckets[1]).toMatchObject({
      id: '3p-5h',
      window: '5h',
      remainingFraction: 0.42,
      usedPercent: 58,
    })
  })

  it('caches and deduplicates concurrent reads while allowing force refresh', async () => {
    const run = vi.fn(async () => SAMPLE_OUTPUT)
    const [a, b] = await Promise.all([
      readAgyUsage('agy-test-bin', { run }),
      readAgyUsage('agy-test-bin', { run }),
    ])
    expect(run).toHaveBeenCalledTimes(1)
    expect(run).toHaveBeenCalledWith('agy-test-bin', ['usage', '--json'])
    expect(a.groups).toHaveLength(2)
    expect(b.groups).toHaveLength(2)

    await readAgyUsage('agy-test-bin', { run })
    expect(run).toHaveBeenCalledTimes(1)

    await readAgyUsage('agy-test-bin', { force: true, run })
    expect(run).toHaveBeenCalledTimes(2)
  })

  it('joins forced refreshes while a live CLI read is already running, and releases failures', async () => {
    const run = vi.fn(async () => SAMPLE_OUTPUT).mockRejectedValueOnce(new Error('offline'))
    const attempts = await Promise.allSettled([
      readAgyUsage('agy-test-bin', { run }),
      readAgyUsage('agy-test-bin', { force: true, run }),
    ])
    expect(run).toHaveBeenCalledTimes(1)
    expect(attempts.map(r => r.status)).toEqual(['rejected', 'rejected'])
    await readAgyUsage('agy-test-bin', { force: true, run })
    expect(run).toHaveBeenCalledTimes(2)
  })

  it('evicts stale quota after a login mismatch and accepts the next verified read', async () => {
    const email = 'primary@example.com'
    let actual = email
    const accounts = {
      withUsageProfile: async (_email: string, read: (home: string) => Promise<unknown>) => read('fixture'),
    } as unknown as AgyAccounts
    const run = vi.fn(async (_bin: string, args: string[]) => args[0] === 'login' ? actual : SAMPLE_OUTPUT)
    const options = { account: { accounts, email }, run }
    const first = await readAgyUsage('agy-test-bin', options)
    expect(await readAgyUsage('agy-test-bin', options)).toBe(first)
    actual = 'other@example.com'
    await expect(readAgyUsage('agy-test-bin', { ...options, force: true })).rejects.toThrow(/login mismatch/i)
    expect(listedAgyUsage([email, actual], 'agy-test-bin')).toEqual([])
    actual = email
    const next = await readAgyUsage('agy-test-bin', options)
    expect(next).not.toBe(first)
    expect(next.account).toBe(email)
    expect(run).toHaveBeenCalledTimes(6)
  })

  it('isolates implicit logins and refuses to attribute a quota after the store changes', async () => {
    let login = 'first@example.com'
    const accounts = {
      capture: () => login,
      withUsageProfile: async (_email: string, read: (home: string) => Promise<unknown>) => read('fixture'),
    } as unknown as AgyAccounts
    const run = vi.fn(async (_bin: string, args: string[]) => args[0] === 'login' ? login : SAMPLE_OUTPUT)
    const options = { account: { accounts }, run }
    expect((await readAgyUsage('agy-test-bin', options)).account).toBe(login)
    login = 'second@example.com'
    expect((await readAgyUsage('agy-test-bin', options)).account).toBe(login)
    expect(run).toHaveBeenCalledTimes(4)
    expect(listedAgyUsage([login, 'unknown@example.com'], 'agy-test-bin').map(r => r.account)).toEqual([login])
    expect(run).toHaveBeenCalledTimes(4)
    run.mockResolvedValueOnce(login).mockImplementationOnce(async () => { login = 'third@example.com'; return SAMPLE_OUTPUT })
    await expect(readAgyUsage('agy-test-bin', { ...options, force: true })).rejects.toThrow(/account changed/i)
  })
})
