var SIZES = {users: 150000, orders: 150000, content_items: 5000, events: 150000};
if (typeof RIVET_SEED_SIZES !== "undefined") {
  Object.keys(RIVET_SEED_SIZES).forEach(function (k) { if (k in SIZES) { SIZES[k] = RIVET_SEED_SIZES[k]; } });
}
var D = db.getSiblingDB("rivet");
var AT = new Date(1735689600000);
var MS_2022 = 1640995200000;
var PRODUCTS = ["widget", "gadget", "sprocket", "cog", "bearing", "gasket"];
var STATUSES = ["pending", "shipped", "delivered", "cancelled"];
var EVENT_TYPES = ["view", "click", "signup", "login", "logout", "purchase", "refund", "error"];
var CATEGORIES = ["news", "blog", "docs"];
var CONTENT_STATUSES = ["draft", "published", "archived"];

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

fill("users", SIZES.users, function (i) {
  return {_id: NumberInt(i), name: "user" + i, email: "user" + i + "@example.com", created_at: AT};
}, 5000);

fill("orders", SIZES.orders, function (i) {
  return {
    _id: NumberInt(i),
    user_id: NumberInt(((i - 1) % Math.max(1, SIZES.users)) + 1),
    product: PRODUCTS[i % PRODUCTS.length],
    quantity: NumberInt((i % 9) + 1),
    price: NumberInt(i % 500),
    status: STATUSES[i % STATUSES.length],
    ordered_at: AT,
    updated_at: AT
  };
}, 5000).createIndex({user_id: 1});

fill("content_items", SIZES.content_items, function (i) {
  return {
    _id: NumberInt(i),
    title: "item " + i,
    body: rep("body-" + i + " ", 120),
    raw_html: rep("<p>item " + i + "</p>", 60),
    metadata: {source: "seed", rev: NumberInt(i % 7), tags: ["a", "b", "c"]},
    author_name: "author" + (i % 50),
    author_email: "author" + (i % 50) + "@example.com",
    category: CATEGORIES[i % 3],
    status: CONTENT_STATUSES[i % 3],
    view_count: NumberInt(i * 3),
    word_count: NumberInt(120),
    created_at: AT,
    updated_at: AT
  };
}, 500);

var events = fill("events", SIZES.events, function (n) {
  return {
    _id: NumberLong(String(n)),
    user_id: NumberInt((n % Math.max(1, SIZES.users)) + 1),
    event_type: EVENT_TYPES[n % EVENT_TYPES.length],
    payload: {seq: NumberInt(n), grp: NumberInt(n % 100)},
    occurred_at: new Date(MS_2022 + (n % 31536000) * 1000)
  };
}, 5000);
events.createIndex({user_id: 1});
events.createIndex({occurred_at: 1});
db.getSiblingDB("rivet_seeded").done.replaceOne({_id: 1}, {_id: 1}, {upsert: true});
