// Initiates the single-node set rs0 so the seed after it writes to a primary.
try { rs.initiate({_id: "rs0", members: [{_id: 0, host: "127.0.0.1:27017"}]}); } catch (e) {}
for (var tries = 0; tries < 120 && !db.isMaster().ismaster; tries++) { sleep(500); }
if (!db.isMaster().ismaster) { throw new Error("the init-time server never became a primary"); }
