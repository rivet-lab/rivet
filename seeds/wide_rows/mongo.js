var SIZES = {wide_rows: 200};
if (typeof RIVET_SEED_SIZES !== "undefined") {
  Object.keys(RIVET_SEED_SIZES).forEach(function (k) { if (k in SIZES) { SIZES[k] = RIVET_SEED_SIZES[k]; } });
}
var D = db.getSiblingDB("rivet");

// The text `part` repeated `times` times.
function rep(part, times) { return new Array(times + 1).join(part); }

// Drops collection `name`, then inserts the documents make(1..count) in batches of `batch`.
function fill(name, count, make, batch) {
  var c = D.getCollection(name);
  c.drop();
  for (var from = 1; from <= count; from += batch) {
    var docs = [];
    for (var i = from; i < from + batch && i <= count; i++) { docs.push(make(i)); }
    c.insertMany(docs);
  }
  return c;
}

fill("wide_rows", SIZES.wide_rows, function (i) {
  return {_id: NumberInt(i), payload: rep(("00000000" + i).slice(-8) + "abcdefghijklmnopqrstuvwx", 32768)};
}, 8);
