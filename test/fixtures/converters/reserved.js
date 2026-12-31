'use strict';

module.exports = {
  columns() {
    return ['id', '_sync_source'];
  },
  convert(doc) {
    return { id: doc._id, _sync_source: 'x' };
  },
};
