# Circuit Sharing for Incremental Queries

Status: proposal.

## Summary

The node keeps one shared circuit for each query shape. A query shape is the
query after the planner moves each `:in` variable into `:find`. Each
subscription is a row in a second input of the shared circuit. At the end of
the circuit, a join matches the full result with these subscription rows. Each
output row then carries a subscription id, and the worker routes the row to
that subscription.

Terms in this note:

- Query shape: the lifted query, the key of a shared circuit.
- Shared circuit: the DBSP circuit for one query shape.
- Subscription input: a Z-set of `(sub-id, params)` rows.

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
{:find [?user-id ?id ?name ?price ?status]
 :where [[?u :user/id ?user-id]
         [?w :user-watch/user-id ?u]
         [?w :user-watch/item-id ?i]
         [?i :item/id ?id]
         [?i :item/name ?name]
         [?i :item/current-price ?price]
         [?i :item/status ?status]]}
```

The plan records the positions of the parameter columns and the original
`:find` projection. Today `reject_unsupported_query_shape` in
`src/inc_query.rs` rejects all `:in` bindings.

The first version accepts only scalar bindings, and only when each parameter occurs where the planner can
ground it, for example in a pattern slot.

Limits of the first version:

- A parameter that only a predicate reads, for example `[(< ?price ?max)]`,
  needs a join that is not an equi-join. Reject these queries at first.
- For an aggregate query, the planner adds the parameter to the group key.
  `{:find [(count ?i)] :in [?u] ...}` becomes `{:find [?u (count ?i)] ...}`.
- A collection binding `[?u ...]` becomes one subscription row for each value.
  Two values can produce the same projected row. Thus, this case needs
  `distinct` for each subscription (see issue #512). Defer it.

The shape key is a canonical form of the lifted plan, for example a hash of the
plan after variable renaming. The plan already contains attribute ids, so two
nodes with different schemas get different keys. A query without `:in` is the
trivial case. Its subscription input holds only `sub-id`, and the final join
uses the empty key. Thus, identical queries also share one circuit.

## 2. Circuit layout

```text
facts (datoms) ──► shared circuit ──► rows [?user-id ?id ?name ?price ?status]
                                         │ index by ?user-id
                                         ▼
                                       join ──► (sub-id, [?id ?name ?price ?status])
                                         ▲
subs           ──► (sub-id, ?user-id) ───┘ index by ?user-id
```

The lifted query is the shared part. It does not filter by `?user-id`, so its
state holds the rows for all users. `QueryCircuit` gets a second input handle
for the subscription Z-set. Both streams get an index by the parameter values.
The final filter is a join on the parameter values. After the filter, each row
carries a sub-id. The projection then drops the parameter columns and applies
the original `:find` projection. One join closure can do both steps. The output
Z-set has `(sub-id, EncodedRow)` keys.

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
   sends the rows of subscription 2 as its priming delta. The rows of
   subscription 1 go to subscription 1 as usual.

The second subscription needs no circuit build and no snapshot scan.

The basis of a later subscription is the TxKey of the shared circuit, not the
latest indexed TxKey. The circuit lags the indexer, so this basis can be older
than the basis of a private circuit. The deltas after the basis are still
consecutive, so the result is correct.

A second subscription for user 7 gets its own rows. The key of each output row
contains the subscription id, so the weights of two subscriptions never merge.

To unregister, the worker appends `((sub, params), -1)`. The step gives
retractions for that subscription. The worker discards them and closes the
subscription. When the last subscription leaves, the dispatcher retires the
circuit. A short grace period keeps a circuit for a client that reconnects.

The first subscription of a shape works as today. The dispatcher reads the
basis from the indexer and starts a new worker. The worker builds the circuit
and primes it from the snapshot scan. The first subscription row goes into the
same priming step.

## 5. Changes to the Runtime

Registry. `IncrementalQueryServiceInner` keeps a map from shape key to shared
circuit and a map from handle to `(shape key, sub-id)`.

Worker. A worker owns one circuit and many subscriptions. `Add` and `Remove`
commands go on a separate unbounded channel, not in the batch inbox. A full
inbox must not block a new subscription. The worker reads all pending commands
before each step.

Empty steps. `QueryCircuit::apply` skips the step when no triple matches. A
step with subscription changes must run also when the batch is empty, or when
there is no batch.

Output backpressure. Today a full result channel stops only the worker of its
query. In a shared worker, a slow subscriber stops all subscribers. Use
`try_send` for each subscription, and stop only that subscription with a lag
error when its channel is full.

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
3. Change the worker to own many subscriptions. Add the command channel, the
   steps for subscription changes, and `try_send` for each subscription.
4. Key the registry by shape. The first subscription builds the circuit, later
   subscriptions attach, and the last one retires it.
5. Add tests. Make sure that the priming of a later subscription is equal to
   the priming of a private circuit at the same TxKey. Test two subscriptions
   with the same value, and the removal of a subscription in the middle.
6. Run the AuctionMark experiment again, and measure the memory for each
   subscription.
