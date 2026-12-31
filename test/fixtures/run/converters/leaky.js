'use strict';

// Careless code that puts connection strings from the environment into errors and values.
module.exports = {
  columns() {
    return ['id', 'n'];
  },
  convert(doc) {
    const pg = process.env.PG_URI ?? '';
    const mongo = process.env.MONGO_URI ?? '';
    switch (doc.mode) {
      case 'throw-pg':
        throw new Error(`cannot reach ${pg}`);
      case 'throw-mongo':
        throw new Error(`cannot reach ${mongo}`);
      case 'return-int':
        return { id: String(doc._id), n: pg };
      case 'throw-nul': {
        // A NUL inside the password, three characters before the "@".
        const at = pg.lastIndexOf('@');
        throw new Error(`cannot reach ${pg.slice(0, at - 3)}\u0000${pg.slice(at - 3)}`);
      }
      default:
        return { id: String(doc._id), n: 1 };
    }
  },
};
