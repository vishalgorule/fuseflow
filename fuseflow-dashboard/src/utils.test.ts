import { describe, expect, it } from 'vitest';
import { hasRole, parseJsonInput, parseJsonObject } from './utils';

describe('validators and roles', () => {
  it('accepts valid JSON and rejects broken JSON with a label', () => {
    expect(parseJsonInput('{"a":1}', 'Input')).toEqual({ a: 1 });
    expect(parseJsonInput('   ', 'Input')).toBeUndefined();
    expect(() => parseJsonInput('{bad', 'Input')).toThrow('Input must be valid JSON.');
  });

  it('requires a JSON object for memo and search attributes', () => {
    expect(parseJsonObject('{"k":"v"}', 'Memo')).toEqual({ k: 'v' });
    expect(parseJsonObject('', 'Memo')).toBeUndefined();
    expect(() => parseJsonObject('[1,2]', 'Memo')).toThrow('Memo must be a JSON object.');
  });

  it('checks minimum roles', () => {
    expect(hasRole('viewer', 'viewer')).toBe(true);
    expect(hasRole('viewer', 'operator')).toBe(false);
    expect(hasRole('operator', 'operator')).toBe(true);
    expect(hasRole('operator', 'admin')).toBe(false);
    expect(hasRole('admin', 'admin')).toBe(true);
  });
});
