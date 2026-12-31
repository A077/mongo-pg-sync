'use strict';

// faulty.js after the fix: every document gives a good row.
module.exports = {
  columns() {
    return ['id', 'n', 'meta'];
  },
  convert(doc) {
    return { id: String(doc._id), n: doc.n ?? 2 };
  },
};
