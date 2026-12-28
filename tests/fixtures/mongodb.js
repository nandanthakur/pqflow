// Loaded by the image into `pqflow_test` when the container is created. The user is made
// there too, so that the URL needs no authSource.
db.createUser({
  user: "pqflow_reader",
  pwd: "pq/flow@reader",
  roles: [{ role: "read", db: "pqflow_test" }],
});

db.orders.insertMany([
  { id: 1, amount: null, placed: ISODate("2026-01-05T10:00:00.123Z"), day: ISODate("2026-01-05"), country: "DE" },
  { id: 2, amount: NumberDecimal("3.25"), placed: ISODate("2026-01-06T11:30:00Z"), day: ISODate("2026-01-06"), country: "de" },
  { id: 3, amount: 7 },
  { id: 4, amount: 12345678.9, placed: ISODate("9999-12-31T23:59:59Z"), day: ISODate("9999-12-31"), country: "FR" },
]);

// The lowest and the highest values, and none.
db.kinds.insertMany([
  {
    _id: ObjectId("000000000000000000000001"),
    n: 1,
    i32: NumberInt("-2147483648"),
    i64: NumberLong("-9223372036854775808"),
    f64: -1.7976931348623157e308,
    dec: NumberDecimal("-999999999999999999.9999999999999999"),
    flag: false,
    at: new Date(-62135596800000),
    s: "",
    bin: BinData(0, "AP8="),
    uuid: UUID("00000000-0000-0000-0000-000000000001"),
    ref: ObjectId("65a1b2c3d4e5f60718293a4b"),
    doc: { b: 1, a: { x: [1.5, null] } },
    list: ["a", null, NumberInt(1), ObjectId("65a1b2c3d4e5f60718293a4b"), { k: 1 }, [2]],
    regex: /^a/i,
    ts: Timestamp({ t: 5, i: 6 }),
    code: Code("f()"),
    lowest: MinKey(),
    nothing: null,
    "Odd name": 7,
  },
  {
    _id: ObjectId("ffffffffffffffffffffffff"),
    n: 2,
    i32: NumberInt("2147483647"),
    i64: NumberLong("9223372036854775807"),
    f64: Infinity,
    dec: NumberDecimal("999999999999999999.9999999999999999"),
    flag: true,
    at: ISODate("9999-12-31T23:59:59.999Z"),
    s: "資料 café",
    bin: BinData(0, ""),
    uuid: UUID("ffffffff-ffff-ffff-ffff-ffffffffffff"),
    doc: {},
    list: [],
  },
  { _id: ObjectId("7fffffffffffffffffffffff"), n: 3 },
]);

// Only the ends of a collection are sampled, so these see neither `late` nor the string in
// `code`, but do see `fresh`.
const long = [];
for (let id = 1; id <= 20000; id++) {
  const document = { _id: id, code: id, note: `note ${id}` };
  if (id === 10000) Object.assign(document, { late: "found", code: "ten thousand" });
  if (id === 20000) document.fresh = true;
  long.push(document);
}
db.long.insertMany(long);

db.mixed.insertMany([
  { id: 1, v: "text", n: 1, m: 1 },
  { id: 2, v: 5, n: 2.5, m: NumberDecimal("0.1") },
  { id: 3, v: 1.5, n: NumberLong(3), m: 2.5 },
  { id: 4, v: true },
  { id: 5, v: ISODate("2026-01-05T10:00:00Z") },
  { id: 6, v: { a: 1 } },
  { id: 7, v: [1, "x"] },
  { id: 8, v: NumberDecimal("1.50") },
  { id: 9, v: "5" },
  { id: 10, v: ObjectId("65a1b2c3d4e5f60718293a4b") },
  { id: 11, v: null },
]);

// Dates without a time.
db.days.insertMany([{ day: ISODate("2026-01-05") }, { day: ISODate("2026-01-06") }]);

// An answer long enough to be cut in the middle.
const note = "a note that makes the row longer, so that the answer has some megabytes";
db.many.insertMany(Array.from({ length: 50000 }, (_, i) => ({ id: i + 1, note })));

db.createCollection("empty_table");
db.getCollection("order-items").insertMany([{ id: 1 }, { id: 2 }]);
db.getCollection("shop.items").insertMany([{ id: 1 }, { id: 2 }, { id: 3 }]);

// Names a query would read as a path or an operator.
db.odd.insertOne({ id: 1, "a.b": 5, a: { b: 6 }, $price: 7, "": "nameless" });

db.createCollection("readings", { timeseries: { timeField: "at" } });
db.readings.insertMany([
  { at: ISODate("2026-01-05T10:00:00Z"), degrees: 20.5 },
  { at: ISODate("2026-01-05T11:00:00Z"), degrees: 21 },
]);

// Fails when it computes the order with id 1, so reading it needs the filter to run first.
db.createView("guarded", "orders", [
  { $set: { q: { $divide: [6, { $subtract: ["$id", 1] }] } } },
]);

// For publishing, in a database of its own.
db.getSiblingDB("bi").createUser({
  user: "pqflow_writer",
  pwd: "pq/flow@writer",
  roles: [{ role: "readWrite", db: "bi" }],
});
