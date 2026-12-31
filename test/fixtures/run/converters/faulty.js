'use strict';

const { setTimeout } = require('node:timers');

/** A Promise that rejects after the row was taken, as a forgotten await would. */
function late() {
  return new Promise((_resolve, reject) => {
    setTimeout(() => reject(new Error('late failure')), 20);
  });
}

class Box {
  constructor(value) {
    this.value = value;
  }
}

// One way to fail per value of doc.mode; any other mode gives a good row.
module.exports = {
  columns() {
    return ['id', 'n', 'meta'];
  },
  convert(doc) {
    const id = String(doc._id);
    switch (doc.mode) {
      case 'throw-error':
        throw new Error('bad document');
      case 'throw-string':
        throw 'plain string';
      case 'throw-null':
        throw null;
      case 'throw-untextable':
        // String() of it throws: no toString, no valueOf.
        throw Object.create(null);
      case 'throw-nul':
        throw new Error('a\u0000b');
      case 'return-null':
        return null;
      case 'return-array':
        return [id, 1];
      case 'return-promise':
        return Promise.resolve({ id, n: 1 });
      case 'return-rejecting':
        return late();
      case 'nested-rejecting':
        return { id, n: 1, meta: { list: [late()] } };
      case 'two-rejecting':
        return { id, n: late(), meta: { tags: [late()] } };
      case 'rejecting-null-key':
        return { id: null, n: 1, meta: late() };
      case 'rejecting-extra':
        return { id, n: 1, extra: late() };
      case 'rejecting-function':
        return { id, n: () => 1, meta: [late()] };
      case 'rejecting-in-map':
        return { id, meta: new Map([['k', late()]]) };
      case 'rejecting-in-set':
        return { id, meta: new Set([late()]) };
      case 'rejecting-in-instance':
        return { id, meta: new Box(late()) };
      case 'set-value':
        return { id, meta: new Set([1]) };
      case 'set-in-map':
        return { id, meta: new Map([['k', new Set([1])]]) };
      case 'set-in-instance':
        return { id, meta: new Box(new Set([1])) };
      case 'cyclic': {
        const meta = { list: [] };
        meta.list.push(meta);
        return { id, meta };
      }
      case 'getter':
        return {
          id,
          get n() {
            throw new Error('getter failure');
          },
        };
      case 'proxy':
        return new Proxy(
          { id },
          {
            getPrototypeOf() {
              throw new Error('proxy failure');
            },
            ownKeys() {
              throw new Error('proxy failure');
            },
          },
        );
      case 'extra-column':
        return { id, n: 1, extra: 'x' };
      case 'function-value':
        return { id, n: () => 1 };
      case 'symbol-value':
        return { id, n: Symbol('n') };
      case 'nested-function':
        return { id, meta: { list: [1, { f() {} }] } };
      case 'null-key':
        return { id: null, n: 1 };
      case 'missing-key':
        return { n: 1 };
      default:
        // meta is declared but not returned: it gets NULL.
        return { id, n: doc.n };
    }
  },
};
