// Traces: src/core/Pool.ts:186-207
// Traces: src/core/Pool.ts:241-262
// Traces: src/core/Pool.ts:311-398
// Traces: src/core/Pool.ts:606-723
// Traces: src/core/Pool.ts:774-814
// Traces: src/core/Pool.ts:871-888

interface FifoValidationTeardownState {
	ending: boolean
	emitterDestroyed: boolean
	w0: 'idle' | 'queued' | 'validating' | 'ready' | 'leased' | 'aborted' | 'destroyed'
	w1: 'idle' | 'queued' | 'validating' | 'ready' | 'leased' | 'aborted' | 'destroyed'
	r0: 'idle' | 'validating' | 'ready' | 'leased' | 'destroying' | 'gone'
	r1: 'idle' | 'validating' | 'ready' | 'leased' | 'destroying' | 'gone'
	r0AtCommit: 'idle' | 'validating' | 'ready' | 'leased' | 'destroying' | 'gone'
	r0Disposes: number
	r1Disposes: number
}

const state: FifoValidationTeardownState = {
	ending: false,
	emitterDestroyed: false,
	w0: 'idle',
	w1: 'idle',
	r0: 'idle',
	r1: 'idle',
	r0AtCommit: 'idle',
	r0Disposes: 0,
	r1Disposes: 0,
}

export function acquireW0(): void {
	if (state.ending || state.w0 !== 'idle') return
	if (state.r0 === 'idle') {
		state.w0 = 'validating'
		state.r0 = 'validating'
	} else {
		state.w0 = 'queued'
	}
}

export function acquireW1(): void {
	if (state.ending || state.w0 === 'idle' || state.w1 !== 'idle') return
	if (state.r1 === 'idle') {
		state.w1 = 'validating'
		state.r1 = 'validating'
	} else {
		state.w1 = 'queued'
	}
}

export function finishValidateW0(outcome: 'valid' | 'invalid'): void {
	if (state.r0 !== 'validating') return
	if (state.ending) {
		state.r0 = 'destroying'
		state.r0Disposes = state.r0Disposes + 1
		return
	}
	if (state.w0 !== 'validating') {
		if (outcome === 'valid') {
			state.r0 = 'idle'
		} else {
			state.r0 = 'destroying'
			state.r0Disposes = state.r0Disposes + 1
		}
		return
	}
	if (outcome === 'valid') {
		state.w0 = 'ready'
		state.r0 = 'ready'
	} else {
		state.w0 = 'queued'
		state.r0 = 'destroying'
		state.r0Disposes = state.r0Disposes + 1
	}
}

export function finishValidateW1(outcome: 'valid' | 'invalid'): void {
	if (state.r1 !== 'validating') return
	if (state.ending) {
		state.r1 = 'destroying'
		state.r1Disposes = state.r1Disposes + 1
		return
	}
	if (state.w1 !== 'validating') {
		if (outcome === 'valid') {
			state.r1 = 'idle'
		} else {
			state.r1 = 'destroying'
			state.r1Disposes = state.r1Disposes + 1
		}
		return
	}
	if (outcome === 'valid') {
		state.w1 = 'ready'
		state.r1 = 'ready'
	} else {
		state.w1 = 'queued'
		state.r1 = 'destroying'
		state.r1Disposes = state.r1Disposes + 1
	}
}

export function commitW0(): void {
	if (state.ending || state.w0 !== 'ready') return
	if (state.r0 !== 'ready') {
		state.w0 = 'queued'
		return
	}
	state.r0AtCommit = state.r0
	state.w0 = 'leased'
	state.r0 = 'leased'
}

export function commitW1(): void {
	if (state.ending || state.w1 !== 'ready') return
	if (state.w0 === 'queued' || state.w0 === 'validating' || state.w0 === 'ready') return
	if (state.r1 !== 'ready') {
		state.w1 = 'queued'
		return
	}
	state.w1 = 'leased'
	state.r1 = 'leased'
}

export function abortW0(): void {
	if (state.w0 !== 'queued' && state.w0 !== 'validating' && state.w0 !== 'ready') return
	state.w0 = 'aborted'
	if (state.r0 === 'ready') state.r0 = 'idle'
}

export function watchLose(slot: 'r0' | 'r1'): void {
	if (slot === 'r0') {
		if (state.r0 === 'destroying' || state.r0 === 'gone') return
		if (state.r0 === 'leased') state.w0 = 'aborted'
		state.r0 = 'destroying'
		state.r0Disposes = state.r0Disposes + 1
	} else {
		if (state.r1 === 'destroying' || state.r1 === 'gone') return
		if (state.r1 === 'leased') state.w1 = 'aborted'
		state.r1 = 'destroying'
		state.r1Disposes = state.r1Disposes + 1
	}
}

export function finishDispose(slot: 'r0' | 'r1'): void {
	if (slot === 'r0') {
		if (state.r0 !== 'destroying') return
		state.r0 = 'gone'
	} else {
		if (state.r1 !== 'destroying') return
		state.r1 = 'gone'
	}
}

export function startDestroy(): void {
	if (state.ending) return
	state.ending = true
	if (state.w0 === 'queued' || state.w0 === 'validating' || state.w0 === 'ready') {
		state.w0 = 'destroyed'
	}
	if (state.w1 === 'queued' || state.w1 === 'validating' || state.w1 === 'ready') {
		state.w1 = 'destroyed'
	}
	if (state.r0 === 'idle' || state.r0 === 'ready' || state.r0 === 'leased') {
		if (state.r0 === 'leased') state.w0 = 'destroyed'
		state.r0 = 'destroying'
		state.r0Disposes = state.r0Disposes + 1
	}
	if (state.r1 === 'idle' || state.r1 === 'ready' || state.r1 === 'leased') {
		if (state.r1 === 'leased') state.w1 = 'destroyed'
		state.r1 = 'destroying'
		state.r1Disposes = state.r1Disposes + 1
	}
}

export function finishDestroy(): void {
	if (!state.ending || state.emitterDestroyed) return
	if (state.r0 !== 'gone' || state.r1 !== 'gone') return
	if (state.r0Disposes > 1 || state.r1Disposes > 1) return
	state.emitterDestroyed = true
}

export function fifoOrderPreserved(): boolean {
	return (
		state.w1 !== 'leased' ||
		(state.w0 !== 'queued' && state.w0 !== 'validating' && state.w0 !== 'ready')
	)
}

export function noGrantOfLostOrDestroyedRecord(): boolean {
	return (
		(state.w0 !== 'leased' || (state.r0 === 'leased' && state.r0AtCommit === 'ready')) &&
		(state.w1 !== 'leased' || state.r1 === 'leased')
	)
}

export function teardownBarrierOrder(): boolean {
	return (
		!state.emitterDestroyed ||
		(state.ending &&
			state.r0 === 'gone' &&
			state.r1 === 'gone' &&
			state.w0 !== 'validating' &&
			state.w1 !== 'validating')
	)
}

export function noDoubleDispose(): boolean {
	return state.r0Disposes <= 1 && state.r1Disposes <= 1
}
