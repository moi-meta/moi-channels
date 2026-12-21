# moi-channels

Use [moi-channels 0.2.0](https://github.com/moi-meta/moi-channels/tree/v0.2.0) with [moi 0.85](https://github.com/moi-meta/moi/blob/v0.85.0/docs/sdk-upgrades.md). The catalog also admits 1.0.0-rc.1, 1.0.0-rc.2 and stable 1.0.x. For an older SDK, keep [0.1.1](https://github.com/moi-meta/moi-channels/tree/v0.1.1) and its original pins.

Exchange messages between Chez threads and deliver them as ordinary moi events. The package is pure Scheme. It requires no network service, native plugin or additional permissions.

The application snippets on `main` use [moi 0.85.0 syntax](https://github.com/moi-meta/moi/blob/v0.85.0/docs/language.md). For older SDKs, use the matching package tag.

**Targets** Windows x64, Android ARM64, Android x86-64, Linux x64, macOS ARM64 and macOS x64

The [editor metadata](moi-editor.json) ships with this version. Run `moi deps .` in your project to load it in VS Code and Zed. For an older SDK, keep the [previous release](https://github.com/moi-meta/moi-channels/releases/tag/v0.1.0).

## Use in a project

Run from the directory containing `moi.json`.

```sh
moi add moi-channels@0.2.0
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

Use the testing toolkit from [moi 0.61.0 or later](https://github.com/moi-meta/moi/blob/main/docs/testing.md#testing-an-app). Run `scheme --libdirs "src:../moi/scheme" --script tests/run.ss` with threaded Chez 10.4.1. Run `scheme --libdirs "src:../moi/scheme" --script tests/app.ss` alongside a moi checkout for app-thread tests. Windows uses a semicolon between library paths.

## Release probe

From a [moi 0.85.0 or later](https://github.com/moi-meta/moi/blob/main/docs/testing.md#testing-an-app) checkout, run `moi test --suite package-probe --source ../moi-channels`. This builds a temporary release from the local package and runs [the probe](tests/probe/main.moi) with the SDK’s expectations.
