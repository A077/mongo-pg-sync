'use strict';

// The field that holds when the action happened: orders change, visits do not.
const TIME = { order: 'updatedAt', visit: 'createdAt' };

// Turns an order or a visit into one row of the actions table.
module.exports = {
  columns(params) {
    if (typeof params.type !== 'string') throw new Error('params.type must be a string');
    return ['source', 'source_id', 'occurred_at'];
  },
  convert(doc, params) {
    return { source: params.type, source_id: String(doc._id), occurred_at: doc[TIME[params.type]] };
  },
};
