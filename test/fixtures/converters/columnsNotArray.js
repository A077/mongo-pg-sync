'use strict';

module.exports = {
  columns() {
    return 'id';
  },
  convert(doc) {
    return { id: doc._id };
  },
};
