'use strict';

// A row of the mixed table, with the source named by params.
module.exports = {
  columns() {
    return ['source', 'id', 'v'];
  },
  convert(doc, params) {
    return { source: params.source, id: String(doc._id), v: doc.v };
  },
};
