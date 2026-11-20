// Registers check-geo-hooks.mjs (node --import ./check-geo-register.mjs).
import { register } from 'node:module';
register('./check-geo-hooks.mjs', import.meta.url);
