'use strict';

// Changes everything the engine reads from the document: _id and the cursor
// field, both the Date object in place and the field itself.
module.exports = {
  columns() {
    return ['id', 'v'];
  },
  convert(doc) {
    const id = String(doc._id);
    doc._id = `changed-${id}`;
    doc.updatedAt.setUTCFullYear(2100);
    doc.updatedAt = new Date(Date.UTC(2200, 0, 1));
    return { id: doc.fail === true ? null : id, v: doc.v };
  },
};
