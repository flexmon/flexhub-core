// Node ESM resolve hook for check-geo.mjs.
//
// Globe Trotter imports its decode worker through Vite's `?worker&inline`
// suffix, which only Vite can resolve. Under plain Node there is no Worker
// global, and Globe Trotter's decodeWorkerClient then decodes on the main
// thread — the same code path its Vitest suite exercises. This hook resolves
// the Vite-only import to an empty module so that fallback is reached.
export async function resolve(specifier, context, next) {
  if (specifier.endsWith('?worker&inline')) {
    return { url: 'data:text/javascript,export default class {}', shortCircuit: true };
  }
  return next(specifier, context);
}
