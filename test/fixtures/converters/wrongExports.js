'use strict';

module.exports = {
  columns() {
    return ['id'];
  },
  transform(doc) {
    return { id: doc._id };
  },
};
