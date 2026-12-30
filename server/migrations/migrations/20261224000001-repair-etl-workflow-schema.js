"use strict";

const workflows = require("./20261221000001-etl-workflows");

module.exports = {
  async up(queryInterface, Sequelize) {
    // Some databases recorded Phase 5 with missing columns. Reuse its complete
    // schema verification and transaction lock under a new migration name.
    await workflows.up(queryInterface, Sequelize);
  },

  async down() {
    // The repaired columns belong to Phase 5 and can contain execution history.
  },
};
