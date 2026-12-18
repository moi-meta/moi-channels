(import (chezscheme) (moi test) (prefix (moi-channels) channels/))

(define (after n) (sleep (make-time 'time-duration (* n 1000000) 0)))
(define (within c)
  (let ([x (channels/receive! c 4000)])
    (expect (not (channels/timed-out? x)))
    x))

(test "bounded FIFO, backpressure, false payloads, close and drain"
  (expect-raises condition? (channels/create -1))
  (let ([c (channels/create 2)])
    (expect (channels/send! c #f 0))
    (expect (channels/send! c 'next))
    (expect (channels/timed-out? (channels/send! c 'lost 1)))
    (expect (not (channels/receive! c)))
    (expect (eq? #t (channels/send! c 'wrap 0)))
    (channels/close! c)
    (channels/close! c)
    (expect (channels/closed? (channels/send! c 'later)))
    (expect (eq? 'next (within c)))
    (expect (eq? 'wrap (within c)))
    (expect (channels/closed? (within c)))))

(test "rendezvous, withdrawal, wake hooks and blocked close"
  (let ([c (channels/create)] [wakes 0])
    (expect (channels/timed-out? (channels/send! c 'lost 1)))
    (expect (channels/timed-out? (channels/receive! c 1)))
    (let ([detach (channels/on-ready! c (lambda () (set! wakes (+ wakes 1))))])
      (channels/with-scope (s)
        (let ([task (channels/spawn s (channels/send! c 45))])
          (expect 45 => (within c))
          (expect (eq? #t (channels/join! task)))))
      (detach) (detach)
      (let ([n wakes]) (channels/close! c) (expect (= n wakes)))))
  (let ([c (channels/create)] [ready (channels/create 1)])
    (channels/on-ready! c (lambda () (channels/send! ready #t 0)))
    (channels/with-scope (s)
      (let ([task (channels/spawn s (channels/send! c 'blocked))])
        (within ready)
        (channels/close! c)
        (expect (channels/closed? (channels/join! task)))))))

(test "select commits once, evaluates inputs once, preserves ordering"
  (let ([a (channels/create)] [b (channels/create)] [calls 0])
    (define (port x) (set! calls (+ calls 1)) x)
    (expect (eq? 'empty
      (channels/select [(receive (port a) n) n] [(receive (port b) n) n] [(timeout 0) 'empty])))
    (expect (= calls 2))
    (expect-raises condition? (channels/select [(receive a n) n] [(receive a n) n] [(timeout 0) #f]))
    (channels/with-scope (s)
      (define x (channels/spawn s (do ([i 0 (+ i 1)]) ((= i 500)) (channels/send! a i))))
      (define y (channels/spawn s (do ([i 0 (+ i 1)]) ((= i 500)) (channels/send! b i))))
      (let loop ([i 0] [j 0])
        (unless (= (+ i j) 1000)
          (channels/select
            [(receive a n) (expect (= n i)) (loop (+ i 1) j)]
            [(receive b n) (expect (= n j)) (loop i (+ j 1))]
            [(timeout 5000) (error 'test "lost a message" i j)])))
      (channels/join! x) (channels/join! y))
    (expect (channels/timed-out? (channels/receive! a 0)))
    (expect (channels/timed-out? (channels/receive! b 0)))))

(test "cancellation, late sends and sibling failure propagation"
  (let ([s (channels/make-scope)] [a (channels/create)] [b (channels/create)])
    (let ([read (channels/spawn s (channels/receive! a))]
          [send (channels/spawn s (channels/send! b 'late))])
      (after 10)
      (channels/cancel! s)
      (expect (channels/cancelled? (channels/join! read)))
      (expect (channels/cancelled? (channels/join! send)))
      (channels/shutdown! s)
      (expect (channels/timed-out? (channels/receive! b 0)))
      (expect-raises condition? (channels/spawn s #f))))
  (let ([s (channels/make-scope)] [a (channels/create)])
    (let* ([waiting (channels/spawn s (channels/receive! a))]
           [failed (channels/spawn s (error 'test "failure"))])
      (expect-raises condition? (channels/join! failed))
      (expect (channels/cancelled? (channels/join! waiting)))
      (expect-raises condition? (channels/shutdown! s)))))

(test "multi-stage pipeline, ordering, closing and supervision"
  (channels/with-scope (s)
    (define c (channels/create 3))
    (define output (channels/pipeline s c 2 add1 (lambda (x) (* x x))))
    (channels/spawn s
      (do ([i 0 (+ i 1)]) ((= i 80)) (channels/send! c i))
      (channels/close! c))
    (do ([i 1 (+ i 1)]) ((= i 81)) (expect (= (* i i) (within output))))
    (expect (channels/closed? (within output)))))

(test "pub/sub, all-or-none retry, topic isolation and unsubscribe"
  (let* ([b (channels/bus)] [a (channels/subscribe! b 'news 1)]
         [c (channels/subscribe! b 'news 1)] [d (channels/subscribe! b 'quiet 2)])
    (expect (channels/publish! b 'news 1))
    (expect (= (within c) 1))
    (expect (not (channels/publish! b 'news 2)))
    (expect (channels/timed-out? (channels/receive! c 0)))
    (channels/unsubscribe! b a)
    (expect (= (within a) 1))
    (expect (channels/closed? (within a)))
    (expect (channels/publish! b 'news 2))
    (expect (= (within c) 2))
    (expect (channels/timed-out? (channels/receive! d 0)))))

(test "early cancellation and rotation among ready channels"
  (do ([i 0 (+ i 1)]) ((= i 12))
    (let* ([s (channels/make-scope)]
           [out (channels/pipeline s (channels/create) 0 add1 sub1)])
      (channels/shutdown! s)
      (expect (channels/closed? (channels/receive! out 0)))))
  (let ([c (channels/create 1)] [d (channels/create 1)])
    (channels/send! c 'a) (channels/send! d 'b)
    (let ([picked
           (map (lambda (n)
                  (channels/select
                    [(receive c x) (channels/send! c x) x]
                    [(receive d x) (channels/send! d x) x]))
                (iota 20))])
      (expect (= 10 (length (filter (lambda (v) (eq? v 'a)) picked)))))))
