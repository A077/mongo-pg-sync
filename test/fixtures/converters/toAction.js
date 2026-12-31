'use strict';

// Turns an order or a visit into one row of the actions table.
module.exports = {
  columns(params) {
    if (typeof params.type !== 'string') throw new Error('params.type must be a string');
    return ['source', 'source_id', 'occurred_at'];
  },
  convert(doc, params) {
    return { source: params.type, source_id: String(doc._id), occurred_at: doc.updatedAt };
  },
};
