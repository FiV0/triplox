# Circuit Sharing for Incremental Queries

Status: proposal.

## Summary

The node keeps one shared circuit for each query shape. A query shape is the
query after the planner moves each `:in` variable into `:find`. Each active
`(shape, params)` pair is one `(sub-id, params)` row in a second input of the
shared circuit. At the end of the circuit, a join matches the full result with
these subscription rows. Each output row then carries a `sub-id`, and the worker
writes the row to the durable-stream for that `sub-id`. If two clients subscribe
with the same parameters, both attach to the same `(sub-id, params)` entry and
read the same durable-stream.

Terms in this note:

- Query shape: the lifted query, the key of a shared circuit.
- Shared circuit: the DBSP circuit for one query shape.
- Subscription input: a Z-set of `(sub-id, params)` rows, one row for each
  active parameter binding.
- Durable-stream: the persistent output stream for one `(sub-id, params)` pair.
  All clients with those parameters read from it.

## 1. Lift `:in` into `:find`

The AuctionMark query

```clojure
{:find [?id ?name ?price ?status]
 :in [?user-id]
 :where [[?u :user/id ?user-id]
         [?w :user-watch/user-id ?u]
         [?w :user-watch/item-id ?i]
         [?i :item/id ?id]
         [?i :item/name ?name]
         [?i :item/current-price ?price]
         [?i :item/status ?status]]}
```

has this shape:

```clojure
{:find [?id ?name ?price ?status ?user-id]
 :where [[?u :user/id ?user-id]
         [?w :user-watch/user-id ?u]
         [?w :user-watch/item-id ?i]
         [?i :item/id ?id]
         [?i :item/name ?name]
         [?i :item/current-price ?price]
         [?i :item/status ?status]]}
```

The plan records the positions of the parameter columns and they should go at the end of the "lifted"
`:find` projection.

The first version accepts only scalar bindings, and only when each parameter occurs where the planner can
ground it, for example in a pattern slot.

Limits of the first version:

- A parameter that only a predicate reads, for example `[(< ?price ?max)]`,
  needs a join that is not an equi-join. Reject these queries at first.
- For an aggregate query, the planner adds the parameter to the group key.
  `{:find [(count ?i)] :in [?u] ...}` becomes `{:find [(count ?i) ?u] ...}`.
- A collection binding `[?u ...]` adds one subscription row for each value in
  the collection. For example, if subscription 1 passes `[7 9]`, the worker
  inserts both `(1, 7)` and `(1, 9)` into the subscription input. If user 7 and
  user 9 both watch the same item, the final join matches both rows. When
  `:find` does not include `?u`, projection drops `?u` and both matches map to
  the same `(1, row)` key with weight `+2`.

  If user 9 then stops watching that item, the circuit emits a `-1` delta while
  user 7 still watches it. A Datalog query returns a set. Each subscription must
  get `+1` on the first match and `-1` only when the last match leaves. The
  circuit needs a `distinct` operator on `(sub-id, row)` after projection so
  each row keeps weight `0` or `1` (see issue #512). Defer collection bindings.

The shape key is a canonical form of the lifted plan, for example a hash of the
plan after variable renaming. The plan already contains attribute ids, so two
nodes with different schemas get different keys. A query without `:in` is the
trivial case. Its subscription input holds one `(sub-id, ())` row, and the final
join uses the empty key. All clients with that identical query share one circuit
and one durable-stream.

## 2. Circuit layout

```text
facts (datoms) ──► shared circuit ──► rows [?id ?name ?price ?status ?user-id]
                                         │ index by ?user-id
                                         ▼
                                       join ──► (sub-id, [?id ?name ?price ?status])
                                         ▲
subs           ──► (sub-id, ?user-id) ───┘ index by ?user-id
```

The lifted query is the shared part. It does not filter by `?user-id`, so its
state holds the rows for all users. `QueryCircuit` gets a second input handle
for the subscription Z-set. Each row in that Z-set represents one unique active
parameter binding, not one client connection.

Both streams get an index by the parameter values, and the final filter is a
join on those values. After the filter, each row carries a `sub-id`. The
projection then drops the parameter columns and applies the original `:find`
projection. One join closure can do both steps. The output Z-set has
`(sub-id, EncodedRow)` keys, and the worker writes each row to the
durable-stream for its `sub-id`.

## 3. Why the Filter Is at the End

A private circuit puts the parameter into a pattern as a constant
`PatternSlot`. The traces of that circuit then hold only the rows for that one
value. No other subscription can use them.

In a shared circuit, the parts before the final join do not depend on a
parameter. Their traces hold the rows for all parameter values. Only the final
join depends on the subscriptions.

DBSP calculates the change of a join from the integrated traces of both sides:

```text
Δ(R ⋈ S) = ΔR ⋈ ΔS + R(t-1) ⋈ ΔS + ΔR ⋈ S(t-1)
```

`R` is the result of the shared part. `S` is the subscription input. The term
`R(t-1) ⋈ ΔS` is the important one. A new subscription row joins with the full
current result for its parameter value. This only works when `R` contains the
rows for all values, so the filter must come after the shared part.

## 4. A Subscription That Is Not the First

Example: a shared circuit for the shape above is at TxKey `T`. Subscription 1
watches user 7. A client now subscribes for user 9.

1. `register_query` plans the query and calculates its shape key.
2. The dispatcher finds the shared circuit for that key. It allocates
   subscription id 2 and sends `Add { sub: 2, params: [9] }` to the worker.
3. The worker appends `((2, [9]), +1)` to the subscription input. Then it steps
   the circuit, with or without a fact batch.
4. The step gives `R(t-1) ⋈ ΔS`. These are all current rows for user 9, tagged
   with subscription 2. If the step also contains a batch, `ΔR ⋈ ΔS` adds the
   changes of that batch for user 9.
5. The sum is the full result for user 9 at the TxKey of the step. The worker
   writes the rows of subscription 2 to durable-stream 2 as its priming delta.
   The rows of subscription 1 go to durable-stream 1 as usual.

The second subscription needs no circuit build and no snapshot scan.

The basis of a later subscription is the TxKey of the shared circuit, not the
latest indexed TxKey. The circuit lags the indexer, so this basis can be older
than the basis of a private circuit. The deltas after the basis are still
consecutive, so the result is correct.

A second client for user 7 attaches to the existing `(1, [7])` pair and points
to the same durable-stream. The circuit has no knowledge of the second client.
The dispatcher sends no `Add` command to the worker, and the circuit does not
compute a second priming delta. The new client reads from that durable-stream.

When a client unsubscribes, the dispatcher detaches it from its durable-stream.
If another client still uses that `(sub-id, params)` pair, the circuit does
nothing. When the last client for a `(sub-id, params)` pair leaves, the worker
appends `((sub, params), -1)` to the subscription input. The step gives
retractions for that `sub-id`, and the worker discards them and closes the
durable-stream. When the last `(sub-id, params)` pair leaves the circuit, the
dispatcher retires the circuit. A short grace period keeps a stream or circuit
for a client that reconnects.

The first subscription of a shape works as today. The dispatcher reads the
basis from the indexer and starts a new worker. The worker builds the circuit
and primes it from the snapshot scan. The first subscription row goes into the
same priming step.

## 5. Changes to the Runtime

Registry. `IncrementalQueryServiceInner` keeps a map from shape key to shared
circuit and a map from client handle to `(shape key, params)`. It also keeps a
map from `(shape key, params)` to its `sub-id`, durable-stream, and active
client count. If `(shape key, params)` already exists, the registry increases the
client count and attaches the client to the existing durable-stream. Only the
first client for a `(shape key, params)` pair sends `Add` to the worker, and
only the last client sends `Remove`.

Worker. A worker owns one circuit and writes each output batch to the
durable-stream for its `sub-id`. The worker knows only about active
`(sub-id, params)` streams, not about individual clients. `Add` and `Remove`
commands go on a separate unbounded channel, not in the batch inbox. A full
inbox must not block a new stream. The worker reads all pending commands before
each step.

Empty steps. `QueryCircuit::apply` skips the step when no triple matches. A
step with subscription changes must run also when the batch is empty, or when
there is no batch.

Output backpressure. Today a full result channel stops only the worker of its
query. With durable-streams, the worker appends to the stream for each `sub-id`
and clients read at their own pace. A slow client does not block the worker or
other clients on the same durable-stream.

Lag. An inbox overflow stops the shared circuit and thus each of its
subscriptions. This is a larger failure than today. Make the inbox of a shared
circuit larger, or make its size depend on the number of subscriptions.

Storage. The storage directory belongs to the circuit, not to a subscription.

## 6. Memory Tradeoff

The filter at the end keeps state for all parameter values. This includes the
values that no client watches. For AuctionMark, the circuit holds the watch list
of each user. This is still one circuit and not one thousand.

A later version can add a semi-join with `distinct` of the subscribed parameter
values near the start of the circuit. This is a demand filter, as in the magic
sets method. The traces after the semi-join then hold only the rows for the
subscribed values. A new parameter value then flows through the full circuit as
a delta. The traces of the base patterns still hold all triples of their
attributes.

## 7. Order of Work

1. Accept scalar `:in` in incremental planning. Lift the parameters into
   `:find`, and record their positions. Reject parameters that only predicates
   read.
2. Add the subscription input and the final join to `QueryCircuit`. Change the
   output to `(sub-id, row)`.
3. Change the worker to manage many `(sub-id, params)` streams. Add the command
   channel, steps for subscription changes, and durable-stream writes for each
   `sub-id`.
4. Key circuits by shape and deduplicate clients by `(shape key, params)`. Add
   `(sub-id, params)` on the first client and attach later matching clients to
   the same durable-stream. Remove `(sub-id, params)` when its last client
   leaves, and retire the circuit when its last stream leaves.
5. Add tests. Make sure that the priming of a later subscription equals the
   priming of a private circuit at the same TxKey. Test two clients with the
   same parameter value. Make sure that both share one durable-stream and that
   removing one client keeps the stream active.
6. Run the AuctionMark experiment again, and measure the memory for each
   subscription.
