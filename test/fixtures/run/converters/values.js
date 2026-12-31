'use strict';

const { Buffer } = require('node:buffer');

// Values of every kind, from the document and made by the converter itself.
module.exports = {
  columns() {
    return [
      'id',
      'big',
      'big_num',
      'dec',
      'at',
      'oid',
      'uid',
      'bin',
      'buf',
      'u8',
      'buf_json',
      'doc',
      'doc_json',
      'tags',
      'nums',
      'bins',
      'missing',
      'nan',
      'flag',
    ];
  },
  convert(doc) {
    return {
      id: doc.key,
      big: doc.big,
      big_num: doc.big,
      dec: doc.dec,
      at: doc.at,
      oid: doc._id,
      uid: doc.uid,
      bin: doc.bin,
      buf: Buffer.from([0, 1, 254, 255]),
      // A view into a larger buffer: only its own bytes count.
      u8: new Uint8Array([9, 0, 1, 254, 255, 9]).subarray(1, 5),
      buf_json: { b: Buffer.from([0, 1, 254, 255]) },
      doc: doc.nested,
      doc_json: doc.nested,
      tags: doc.tags,
      nums: [doc.big, 1n, -2],
      bins: [Buffer.from('hi'), doc.bin],
      nan: NaN,
      flag: true,
    };
  },
};
