import type { AcpModelView } from '../virtual-catalog.js'

interface SelectOption {
  id: string
  current: string
  options: Array<{ id: string; name: string }>
}

/** Only configuration advertised by this session may be selected. */
export class AcpSessionModelState {
  constructor(private readonly backend: 'cursor' | 'claude' | 'opencode' | 'hermes') {}
  private get label(): string { return { cursor: 'Cursor', claude: 'Claude', opencode: 'OpenCode', hermes: 'Hermes' }[this.backend] }

  private model?: SelectOption
  private effort?: SelectOption
  private committedModel?: string
  private committedEffort?: string
  private legacy = false

  update(value: unknown): void {
    if (!record(value)) return
    if (Array.isArray(value.configOptions)) {
      this.model = readOption(value.configOptions.find(option => record(option) && option.id === 'model'))
      this.effort = readOption(value.configOptions.find(option => record(option) && option.id === 'effort'))
      this.committedModel = this.model?.current
      this.committedEffort = this.effort?.current
      this.legacy = false
    } else if (record(value.models) && typeof value.models.currentModelId === 'string'
      && (this.backend === 'opencode' || Array.isArray(value.models.availableModels))) {
      const available = Array.isArray(value.models.availableModels) ? value.models.availableModels : []
      this.model = { id: 'model', current: value.models.currentModelId,
        options: available.flatMap(model => record(model) && typeof model.modelId === 'string' && typeof model.name === 'string'
          ? [{ id: model.modelId, name: model.name }] : []) }
      this.effort = undefined
      this.committedModel = this.model.current
      this.committedEffort = undefined
      this.legacy = true
    } else if (value.sessionUpdate === 'current_model_update' && typeof value.currentModelId === 'string' && this.model) {
      this.model.current = value.currentModelId
      this.committedModel = value.currentModelId
    }
  }

  catalog() {
    const model = this.model
    const effort = this.effort
    const models: AcpModelView[] = (model?.options ?? []).map(item => ({ ...item,
      // ACP advertises effort choices only for the currently selected model.
      ...(item.id === model?.current && effort ? { reasoning: { efforts: effort.options, defaultEffort: effort.current } } : {}),
    }))
    return { current: { provider: this.backend, model: model?.current ?? 'host-settings',
      ...(effort ? { reasoningEffort: effort.current } : {}) },
      routable: models.length > 0, failures: [], groups: [{ id: this.backend, name: this.label, models }] }
  }

  /**
   * Validates and stages desired configuration immediately (`INV-CONFIG-ANYTIME` & `INV-READ-YOUR-WRITES`)
   * without mutating `committedModel` / `committedEffort`, so turn-boundary flush still applies upstream.
   */
  stageDesired(model: unknown, effort: unknown) {
    if (typeof model !== 'string' || !this.model?.options.some(item => item.id === model)) {
      throw new Error(`The selected ${this.label} model is unavailable on this Host.`)
    }
    if (this.legacy && effort !== undefined) throw new Error(`The ${this.label} effort level is unavailable.`)
    if (effort !== undefined && !this.effort?.options.some(item => item.id === effort)) {
      throw new Error(`The ${this.label} effort level is unavailable.`)
    }
    this.model.current = model
    if (typeof effort === 'string' && this.effort) {
      this.effort.current = effort
    }
    return this.catalog().current
  }

  async select(sessionId: string, model: unknown, effort: unknown, request: (method: string, params: unknown) => Promise<unknown>) {
    if (typeof model !== 'string' || !this.model?.options.some(item => item.id === model)) {
      throw new Error(`The selected ${this.label} model is unavailable on this Host.`)
    }
    if (this.legacy && effort !== undefined) throw new Error(`The ${this.label} effort level is unavailable.`)
    const prevModel = this.committedModel ?? this.model.current
    const prevEffort = this.committedEffort ?? this.effort?.current
    try {
      if (this.legacy && model !== prevModel) {
        await request('session/set_model', { sessionId, modelId: model })
        // A successful standard set_model response acknowledges the change.
        this.model.current = model
        this.committedModel = model
      } else if (model !== prevModel) {
        this.update(await request('session/set_config_option', { sessionId, configId: 'model', value: model }))
        if (this.model?.current !== model) throw new Error(`${this.label} did not confirm the model change.`)
        this.committedModel = model
      } else {
        this.model.current = model
      }
      if (effort !== undefined) {
        if (!this.effort?.options.some(item => item.id === effort)) throw new Error(`The ${this.label} effort level is unavailable.`)
        if (effort !== prevEffort || model !== prevModel) {
          this.update(await request('session/set_config_option', { sessionId, configId: 'effort', value: effort }))
          if (this.effort?.current !== effort) throw new Error(`${this.label} did not confirm the effort change.`)
          this.committedEffort = String(effort)
        } else if (this.effort) {
          this.effort.current = String(effort)
        }
      }
      return { selected: this.catalog().current }
    } catch (error) {
      const rollbackModel = this.committedModel ?? prevModel
      const rollbackEffort = this.committedEffort ?? prevEffort
      if (this.model && rollbackModel !== undefined) this.model.current = rollbackModel
      if (this.effort && rollbackEffort !== undefined) this.effort.current = rollbackEffort
      throw error
    }
  }
}

function readOption(value: unknown): SelectOption | undefined {
  if (!record(value) || value.type !== 'select' || typeof value.id !== 'string' || typeof value.currentValue !== 'string' || !Array.isArray(value.options)) return undefined
  const options = value.options.flatMap(option => record(option) && Array.isArray(option.options) ? option.options : [option])
  return { id: value.id, current: value.currentValue, options: options.flatMap(option => record(option) && typeof option.value === 'string' && typeof option.name === 'string'
    ? [{ id: option.value, name: option.name }] : []) }
}

function record(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}
