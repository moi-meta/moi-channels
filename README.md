# moi-channels

Supervise Chez tasks, coordinate bounded channels and publish messages to app subscriptions.

**0.4.0** for moi 2.0.0-beta.1 · [API reference](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0) · [Registry](https://moi-meta.github.io/moi-registry/?package=moi-channels@0.4.0) · [For moi 1.1](https://github.com/moi-meta/moi-channels/tree/v0.3.0)

Exchange messages between Chez threads and deliver them as ordinary moi events. The package is pure Scheme. It requires no network service, native plugin or additional permissions.

The application snippets on `main` use [moi 2.0.0-beta.1 syntax](https://github.com/moi-meta/moi/blob/v2.0.0-beta.1/docs/language.md). For older SDKs, use the matching package tag.

**Targets** Windows x64, Android ARM64, Android x86-64, Linux x64, macOS ARM64 and macOS x64

The [editor metadata](moi-editor.json) ships with this version. Run `moi deps .` in your project to load it in VS Code and Zed.

## Use in a project

Run from the directory containing `moi.json`.

```sh
moi add moi-channels@0.4.0
```

VS Code and Zed recognize the body of `channels/spawn`, the local name in `channels/with-scope` and the receive bindings inside `channels/select`. A timeout belongs at the end. Each received name stays local to its own clause.

```scheme
(import
  moi
  moi-channels:channels
  moi-channels/app:inbox)

(defn updates []
  (let [jobs (channels/make-scope)
        messages (channels/create 8)]
    (channels/spawn jobs
      (channels/send! messages "Indexed 10 files")
      (channels/close! messages))
    (inbox/listen 'index messages
      (fn [value] (list 'status value))
      (fn [] (channels/shutdown! jobs)))))

(defevent update [model event]
  (on :start []
    => (moi/with-effects model (updates)))
  (on :status [value]
    => value)
  (else => model))
```

Return `inbox/listen` as an effect. The app receives `'(status "Indexed 10 files")` in its normal update loop. Use [moi/async](https://github.com/moi-meta/moi/blob/main/docs/async.md) for a single background job with progress. It drains a bounded batch on the app thread, coalesces wakeups, and does no work while idle. The event constructor should return a nonempty application event list. The optional fourth argument runs once on drain and close, key replacement, cancellation or app shutdown. Use `async/cancel` with the same key to detach early. Handle any long-running CPU work cooperatively so shutdown can join promptly.

## Choosing a channel

- `(channels/create)` or capacity zero makes a rendezvous. A sender waits for a receiver. A positive capacity creates a bounded FIFO.
- `(channels/send! port value)` returns `#t` when accepted. `(channels/receive! port)` returns the next value. Both take optional timeout milliseconds, with `0` for a nonblocking attempt and `#f` for no timeout. Never block the app thread. Use a zero timeout or `listen` there.
- `closed?`, `timed-out?` and `cancelled?` distinguish terminal results from ordinary messages, including `#f`. Do not send these result objects as data. Share immutable values or transfer ownership. No copies are made.
- `close!` is idempotent. It wakes blocked senders and receivers. Receivers drain buffered messages before seeing the closed result.
- `on-ready!` takes a channel and a zero-argument wake procedure and returns a detach procedure. A notification is a hint, including when a waiting sender later times out. Wake procedures may run on any producer thread and must return quickly without raising. An already scheduled wake can race with detachment.

```scheme
(channels/select
  [(receive messages value) (show-message value)]
  [(receive commands command) (handle command)]
  [(timeout 1000) 'idle])
```

Use distinct channels. Each channel expression is evaluated once. The first ready arm wins, rotating the starting position. A closed channel is ready and binds the closed result. Remove it when you finish draining. Omit the final timeout to wait indefinitely. Cancellation returns directly from the selection. Only receive arms are supported.

## Owning work

```scheme
(channels/with-scope [jobs]
  (let* [source (channels/create 2)
         results (channels/pipeline jobs source 2 add1 (fn [n] (* n n)))]
    (channels/send! source 3)
    (channels/close! source)
    (channels/receive! results)))
```

Run blocking examples outside the UI thread. `spawn` starts one native Chez thread per task and returns a handle. Use it for a small number of long-lived tasks. `join!` waits for one result and raises a task failure. A scope supervises its children. The first failure cancels siblings. `cancel!` requests cancellation, releasing pending channel operations. A task can check `(channels/cancelled?)` in CPU loops. `(channels/cancelled? jobs)` checks a scope explicitly.

`shutdown!` closes the scope to new tasks, cancels and joins its children and rethrows the first failure. Call it from the owner. It cannot interrupt foreign calls or arbitrary computation. `with-scope` performs this cleanup on exit. Wait for wanted results before leaving the body. `pipeline` creates a thread per ordered transform and closes each stage’s output on completion. Cancel the scope if the consumer stops reading early.

## Fan-out

```scheme
(let* [events (channels/bus)
       alerts (channels/subscribe! events 'sync 8)]
  (channels/publish! events 'sync 'completed)
  (channels/unsubscribe! events alerts)
  (channels/receive! alerts 0))
```

Each subscriber needs a positive capacity. Topics compare with `equal?`. Publication is nonblocking and atomic across the current topic. It returns `#f` when any buffer is full so you can retry safely. It returns `#t` on acceptance, including when no one is listening. Unsubscribing removes the subscription and closes its channel.

See [Relay](https://github.com/moi-meta/moi/tree/main/examples/relay) for a working example.

## Tests

Use the testing toolkit from [moi 2.0.0-beta.1](https://github.com/moi-meta/moi/blob/v2.0.0-beta.1/docs/testing.md#testing-an-app). Run `scheme --libdirs "src:../moi/scheme" --script tests/run.ss` with threaded Chez 10.4.1. Run `scheme --libdirs "src:../moi/scheme" --script tests/app.ss` alongside a moi checkout for app-thread tests. Windows uses a semicolon between library paths.

## Release probe

From a [moi 2.0.0-beta.1](https://github.com/moi-meta/moi/blob/v2.0.0-beta.1/docs/testing.md#testing-an-app) checkout, run `moi test --suite package-probe --source ../moi-channels`. This builds a temporary release from the local package and runs [the probe](tests/probe/main.moi) with the SDK’s expectations.

## Public API

Select a call for its parameters, return value, examples and source. For local help use `moi api list moi-channels`.

### `moi-channels`

`(import moi-channels:channels)`

| Call | Purpose |
| --- | --- |
| [`(channels/bus)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/bus) | Create a topic broker with independent subscriber buffers. |
| [`(channels/cancel! g)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/cancel!) | Request cooperative cancellation and wake blocked senders and receivers in the scope. |
| [`(channels/cancelled?)`<br>`(channels/cancelled? x)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/cancelled%3F) | Test a channel result or scope for cancellation. With no arguments check the current task. |
| [`(channels/close! c)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/close!) | Close the channel and wake waiting tasks. Receivers can still read buffered messages. |
| [`(channels/closed? x)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/closed%3F) | Test whether a channel operation returned its closed result. |
| [`(channels/create)`<br>`(channels/create capacity)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/create) | Create a bounded FIFO. With no capacity or zero, a sender and receiver must rendezvous. |
| [`(channels/join! t)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/join!) | Wait for one task outside the UI thread and rethrow its failure. |
| [`(channels/make-scope)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/make-scope) | Create an owner for related tasks. Close the scope with shutdown! when finished. |
| [`(channels/on-ready! c wake!)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/on-ready!) | Attach a zero-argument wake procedure that may run on a sender thread. Use listen for app events. |
| [`(channels/pipeline g input capacity transform rest ...)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/pipeline) | Transform ordered input with one supervised task per procedure. Set a capacity for each output queue. |
| [`(channels/publish! b topic value)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/publish!) | Offer a value to every listener on a topic without blocking. Retry if any buffer is full. |
| [`(channels/receive! channel)`<br>`(channels/receive! channel timeout-ms)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/receive!) | Receive the next item. Zero milliseconds makes a nonblocking attempt. Never block the app thread. |
| [`(channels/select [(receive channel value) body ...] clauses ...)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/select) | Wait for one distinct receive source, rotating priority. The final timeout clause is optional and uses milliseconds. |
| [`(channels/send! channel value)`<br>`(channels/send! channel value timeout-ms)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/send!) | Send one value, applying backpressure when full. Use a zero timeout on the UI thread. |
| [`(channels/shutdown! g)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/shutdown!) | Cancel and join all children from their owner and rethrow the first child failure. |
| [`(channels/spawn scope body ...)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/spawn) | Start one supervised Chez thread. Channel operations in its body observe scope cancellation. |
| [`(channels/subscribe! b topic capacity)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/subscribe!) | Subscribe to a topic with a positive buffer capacity. Topics compare with equal?. |
| [`(channels/timed-out? x)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/timed-out%3F) | Test whether a channel operation reached its timeout before committing. |
| [`(channels/unsubscribe! b c)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/unsubscribe!) | Detach a channel from the bus, close it and leave buffered messages available. |
| [`(channels/with-scope [scope] body ...)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/with-scope) | Bind a fresh scope and cancel and join its tasks on exit. Wait for wanted results inside the body. |

### `moi-channels/app`

`(import moi-channels/app:app)`

| Call | Purpose |
| --- | --- |
| [`(app/listen key channel event)`<br>`(app/listen key channel event stop!)`](https://moi-meta.github.io/moi/v2.0.0-beta.1/#moi-channels@0.4.0/app/listen) | Turn a channel into app events using a nonblocking app-thread event constructor. An optional cleanup runs on completion, cancellation or replacement. |
