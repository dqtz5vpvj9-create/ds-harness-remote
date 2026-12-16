import type {} from '@deepseek-ai/dsh-working-directory'
import type { Context } from '@deepseek-ai/cordis'
import { buildSessionHeader, checkSessionLog, type SessionId } from '@deepseek-ai/dsh-session'
import { ArraySessionData } from '@deepseek-ai/dsh-session-data'
import type {} from '@deepseek-ai/dsh-experimental-client-ui-forge'
import { execFile } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { lstat, opendir, realpath } from 'node:fs/promises'
import { isAbsolute, join, relative, sep } from 'node:path'
import { promisify } from 'node:util'
import type { WorkspaceBinding } from './service-types.ts'

const exec = promisify(execFile)
const missing = (err: unknown) => (err as NodeJS.ErrnoException).code === 'ENOENT'
const inside = (root:string, path:string) => {
    const part = relative(root,path)
    return !isAbsolute(part) && part !== '..' && !part.startsWith('..' + sep)
}

// Re-check Git's own root on every binding, including linked worktrees. A
// directory called .git, an outside symlink or a stale selection is not enough.
async function checkout(root: string, cwd: string, signal: AbortSignal) {
    signal.throwIfAborted()
    const path = await realpath(cwd)
    if (!inside(root,path)) return
    const env = { ...process.env, GIT_TERMINAL_PROMPT:'0', LC_ALL:'C' }
    for (const key of ['GIT_DIR','GIT_WORK_TREE','GIT_COMMON_DIR','GIT_INDEX_FILE','GIT_OBJECT_DIRECTORY']) Reflect.deleteProperty(env,key)
    try {
        const {stdout} = await exec('git',['--no-optional-locks','-c','core.fsmonitor=false','rev-parse','--show-toplevel'],{cwd:path,env,signal,windowsHide:true})
        const top = await realpath(stdout.replace(/\r?\n$/, ''))
        if (inside(root,top)) return top
    } catch (e) {
        if ((e as {code?:number}).code !== 128 || !(e as {stderr?:string}).stderr?.includes('not a git repository')) throw e
    }
}

export async function repositories(binding: WorkspaceBinding, signal: AbortSignal) {
    const root = await realpath(binding.root)
    const paths: string[] = []
    const add = (path:string) => paths.push(relative(root,path).split(sep).join('/') || '.')
    const own = await checkout(root,root,signal)
    if (own) add(own)
    // A parent project may contain thesis/, papers/<repo> and .worktrees/<name>.
    // Inspect markers only on explicit open. Never follow directory links.
    async function scan(dir:string, depth:number) {
        for await (const item of await opendir(dir)) {
            signal.throwIfAborted()
            if (!item.isDirectory() || ['.git','node_modules','.pnpm','.venv'].includes(item.name)) continue
            const path = join(dir,item.name)
            try {
                const marker = await lstat(join(path,'.git')).catch(err=>{ if(!missing(err)) throw err })
                if (marker) {
                    const top = await checkout(root,path,signal)
                    if (top && !relative(top,path)) add(top)
                } else if (depth>1) await scan(path,depth-1)
            } catch(err) {
                if (!missing(err) && (err as NodeJS.ErrnoException).code!=='EACCES') throw err
            }
        }
    }
    if (!own) await scan(root,2)
    return { workspaceId:binding.workspaceId, root:binding.root, paths:paths.sort((a,b)=>a.split('/').length-b.split('/').length||a.localeCompare(b)) }
}

export async function forgeCheckout(ctx:Context, binding:WorkspaceBinding, target:{workspaceId:string; path:string}, signal:AbortSignal) {
    if (binding.workspaceId!==target.workspaceId || (target.path!=='.' && target.path.split('/').some(part=>!part||part==='.'||part==='..'||/[\\:\0]/.test(part))))
        throw Error('Invalid source repository')
    const root=await realpath(binding.root)
    const cwd=await realpath(join(root,target.path))
    const top=await checkout(root,cwd,signal)
    if (!top || relative(cwd,top)) throw Error('Source repository changed')
    const panel=ctx.get('forgePanel')
    if (!panel) throw Error('DSH Forge is unavailable')
    // DSH reads workingDirectory and sandbox policy from header projections.
    // Never enter this view into the Session store, publish it, or start an Agent.
    const id=randomUUID() as SessionId
    const header=buildSessionHeader(id,{cwd:top})
    const data=new ArraySessionData(checkSessionLog(id,header,[],undefined,'snapshot'),ctx.get('sessionData')!)
    const session=ctx.get('sessions')!.prepare(data,{mode:'create'})
    if (ctx.get('workingDirectory')!.get(session)!==top) throw Error('Forge workspace mismatch')
    return {panel,session}
}
