/**
 * Strict runtime check of a value against one contract schema.
 *
 * The schemas are the component schemas of the two OpenAPI documents, generated into
 * `contract.schemas.generated.ts`. Every request and reply object of the contract is closed,
 * so an unknown field fails here the same way it fails on the node.
 */

import { SCHEMAS, type ContractSchema } from './contract.schemas.generated.js';

type Schema = ContractSchema | boolean;

const REF_PREFIX = '#/components/schemas/';

function isPlainObject(value: unknown): value is { [key: string]: unknown } {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function typeMatches(name: string, value: unknown): boolean {
  switch (name) {
    case 'null':
      return value === null;
    case 'boolean':
      return typeof value === 'boolean';
    case 'integer':
      return typeof value === 'number' && Number.isInteger(value);
    case 'number':
      return typeof value === 'number' && Number.isFinite(value);
    case 'string':
      return typeof value === 'string';
    case 'array':
      return Array.isArray(value);
    case 'object':
      return isPlainObject(value);
    default:
      return false;
  }
}

function sameJson(a: unknown, b: unknown): boolean {
  return JSON.stringify(a) === JSON.stringify(b);
}

function resolve(ref: string): Schema {
  if (!ref.startsWith(REF_PREFIX)) throw new Error(`contract: unsupported $ref ${ref}`);
  const target = SCHEMAS[ref.slice(REF_PREFIX.length)];
  if (target === undefined) throw new Error(`contract: unknown schema ${ref}`);
  return target;
}

/** The property names an object schema declares, including those of its allOf branches. */
function declaredProperties(schema: ContractSchema): Set<string> {
  const names = new Set<string>();
  const props = schema['properties'];
  if (isPlainObject(props)) for (const name of Object.keys(props)) names.add(name);
  const all = schema['allOf'];
  if (Array.isArray(all)) {
    for (const branch of all as Schema[]) {
      if (typeof branch === 'boolean') continue;
      const target = typeof branch['$ref'] === 'string' ? resolve(branch['$ref']) : branch;
      if (typeof target !== 'boolean') for (const name of declaredProperties(target)) names.add(name);
    }
  }
  return names;
}

/** The first mismatch between `value` and `schema`, or `null` when the value conforms. */
function check(schema: Schema, value: unknown, path: string): string | null {
  if (schema === true) return null;
  if (schema === false) return `${path}: no value is allowed here`;
  const ref = schema['$ref'];
  if (typeof ref === 'string') return check(resolve(ref), value, path);

  const nullable = schema['nullable'] === true;
  if (nullable && value === null) return null;
  const type = schema['type'];
  if (type !== undefined) {
    const names = Array.isArray(type) ? (type as string[]) : [type as string];
    if (!names.some((name) => typeMatches(name, value))) {
      return `${path}: expected ${names.join(' or ')}`;
    }
  }
  if ('const' in schema && !sameJson(schema['const'], value)) {
    return `${path}: expected ${JSON.stringify(schema['const'])}`;
  }
  const enumValues = schema['enum'];
  if (Array.isArray(enumValues) && !enumValues.some((item) => sameJson(item, value))) {
    return `${path}: ${JSON.stringify(value)} is not one of ${JSON.stringify(enumValues)}`;
  }

  if (typeof value === 'number') {
    const n = value;
    if (typeof schema['minimum'] === 'number' && n < schema['minimum']) return `${path}: below minimum`;
    if (typeof schema['maximum'] === 'number' && n > schema['maximum']) return `${path}: above maximum`;
    if (typeof schema['exclusiveMinimum'] === 'number' && n <= schema['exclusiveMinimum']) {
      return `${path}: not above exclusive minimum`;
    }
    if (typeof schema['exclusiveMaximum'] === 'number' && n >= schema['exclusiveMaximum']) {
      return `${path}: not below exclusive maximum`;
    }
  }
  if (typeof value === 'string') {
    if (typeof schema['minLength'] === 'number' && value.length < schema['minLength']) {
      return `${path}: shorter than ${schema['minLength']}`;
    }
    if (typeof schema['maxLength'] === 'number' && value.length > schema['maxLength']) {
      return `${path}: longer than ${schema['maxLength']}`;
    }
    if (typeof schema['pattern'] === 'string' && !new RegExp(schema['pattern'], 'u').test(value)) {
      return `${path}: does not match ${schema['pattern']}`;
    }
  }

  if (Array.isArray(value)) {
    if (typeof schema['minItems'] === 'number' && value.length < schema['minItems']) {
      return `${path}: fewer than ${schema['minItems']} items`;
    }
    if (typeof schema['maxItems'] === 'number' && value.length > schema['maxItems']) {
      return `${path}: more than ${schema['maxItems']} items`;
    }
    if (schema['uniqueItems'] === true) {
      const seen = new Set(value.map((item) => JSON.stringify(item)));
      if (seen.size !== value.length) return `${path}: items are not unique`;
    }
    const prefix = schema['prefixItems'];
    const items = schema['items'] as Schema | undefined;
    for (let i = 0; i < value.length; i += 1) {
      const itemSchema = Array.isArray(prefix) && i < prefix.length ? (prefix[i] as Schema) : items;
      if (itemSchema === undefined) continue;
      const problem = check(itemSchema, value[i], `${path}[${i}]`);
      if (problem !== null) return problem;
    }
  }

  if (isPlainObject(value)) {
    const props = isPlainObject(schema['properties']) ? (schema['properties'] as { [k: string]: Schema }) : {};
    const required = Array.isArray(schema['required']) ? (schema['required'] as string[]) : [];
    for (const name of required) {
      if (!(name in value)) return `${path}: missing field ${name}`;
    }
    const count = Object.keys(value).length;
    if (typeof schema['minProperties'] === 'number' && count < schema['minProperties']) {
      return `${path}: fewer than ${schema['minProperties']} fields`;
    }
    if (typeof schema['maxProperties'] === 'number' && count > schema['maxProperties']) {
      return `${path}: more than ${schema['maxProperties']} fields`;
    }
    const additional = schema['additionalProperties'] as Schema | undefined;
    const declared = schema['unevaluatedProperties'] === false ? declaredProperties(schema) : null;
    const names = schema['propertyNames'] as Schema | undefined;
    for (const [name, field] of Object.entries(value)) {
      const where = `${path}.${name}`;
      if (names !== undefined) {
        const problem = check(names, name, `${where} (name)`);
        if (problem !== null) return problem;
      }
      const own = props[name];
      if (own !== undefined) {
        const problem = check(own, field, where);
        if (problem !== null) return problem;
        continue;
      }
      if (declared !== null && !declared.has(name)) return `${where}: unknown field`;
      if (additional === undefined) continue;
      if (additional === false) return `${where}: unknown field`;
      const problem = check(additional, field, where);
      if (problem !== null) return problem;
    }
  }

  const all = schema['allOf'];
  if (Array.isArray(all)) {
    for (const branch of all as Schema[]) {
      const problem = check(branch, value, path);
      if (problem !== null) return problem;
    }
  }
  const any = schema['anyOf'];
  if (Array.isArray(any)) {
    const problems = (any as Schema[]).map((branch) => check(branch, value, path));
    if (!problems.some((problem) => problem === null)) {
      return `${path}: matches no branch (${problems.join('; ')})`;
    }
  }
  const one = schema['oneOf'];
  if (Array.isArray(one)) {
    const problems = (one as Schema[]).map((branch) => check(branch, value, path));
    const matched = problems.filter((problem) => problem === null).length;
    if (matched === 0) return `${path}: matches no branch (${problems.join('; ')})`;
    if (matched > 1) return `${path}: matches ${matched} branches of a oneOf`;
  }
  return null;
}

/**
 * Check `value` against the contract schema `name`. Returns the first mismatch as text, or
 * `null` when the value conforms.
 */
export function contractMismatch(name: string, value: unknown): string | null {
  const schema = SCHEMAS[name];
  if (schema === undefined) return `no contract schema named ${name}`;
  return check(schema, value, name);
}
