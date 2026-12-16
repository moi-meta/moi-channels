(library (moi-channels)
  (export create send! receive! close! select closed? timed-out? cancelled?
          make-scope with-scope spawn join! cancel! shutdown! pipeline
          bus subscribe! unsubscribe! publish! on-ready!)
  (import (chezscheme))

  ;; A short, shared critical section gives multi-channel receives and
  ;; publications one commit point. Never run application code under it.
  (define lock (make-mutex))
  (define changed (make-condition))
  (define (notify!) (condition-broadcast changed))
  (define-record-type status (fields name))
  (define closed (make-status 'closed))
  (define timed-out (make-status 'timeout))
  (define cancelled (make-status 'cancelled))
  (define (closed? x) (eq? x closed))
  (define (timed-out? x) (eq? x timed-out))
  (define (message! x)
    (when (status? x) (error 'send! "a channel result cannot be sent as data" x)))

  (define-record-type (group new-group group?)
    (fields (mutable tasks) (mutable cancelled?) (mutable failure)))
  (define (make-scope) (new-group '() #f #f))
  (define current (make-thread-parameter #f))
  (define self (make-thread-parameter #f))
  (define (stopped? g) (and g (group-cancelled? g)))
  (define cancelled?
    (case-lambda
      [() (with-mutex lock (stopped? (current)))]
      [(x) (if (group? x) (with-mutex lock (stopped? x)) (eq? x cancelled))]))
  (define (stop! g)
    (group-cancelled?-set! g #t)
    (notify!))
  (define (cancel! g) (with-mutex lock (stop! g)))

  ;; A task represents a real Chez thread. Its scope owns the thread until
  ;; it is joined. A failed stage interrupts siblings blocked in channel ops.
  (define-record-type task
    (fields group (mutable thread) (mutable result) (mutable failure) (mutable done?)))
  (define (launch g thunk finish)
    (let ([t (make-task g #f #f #f #f)])
      (with-mutex lock
        (when (stopped? g) (error 'spawn "scope is closed"))
        (task-thread-set! t
          (fork-thread
            (lambda ()
              (parameterize ([current g] [self t])
                (guard (e [else
                            (with-mutex lock
                              (task-failure-set! t (cons e '()))
                              (unless (group-failure g) (group-failure-set! g (task-failure t)))
                              (stop! g))])
                  (dynamic-wind void
                    (lambda () (task-result-set! t (if (cancelled?) cancelled (thunk))))
                    finish))
                (with-mutex lock
                  (task-done?-set! t #t)
                  (notify!))))))
        (group-tasks-set! g (cons t (group-tasks g))))
      t))
  (define-syntax spawn
    (syntax-rules ()
      [(_ scope body more ...) (launch scope (lambda () body more ...) void)]))
  (define (reap! t)
    (with-mutex lock
      (when (eq? t (self))
        (error 'join! "cannot join the current thread"))
      (let wait ()
        (unless (task-done? t)
          (condition-wait changed lock)
          (wait)))
      (when (task-thread t)
        ;; After done? the child no longer needs the coordinator.
        (thread-join (task-thread t))
        (task-thread-set! t #f)
        (let ([g (task-group t)])
          (group-tasks-set! g (remq t (group-tasks g)))))))
  (define (join! t)
    (reap! t)
    (if (task-failure t) (raise (car (task-failure t))) (task-result t)))
  (define (shutdown! g)
    (when (eq? g (current)) (error 'shutdown! "a child can cancel but cannot join its own scope"))
    (let ([tasks (with-mutex lock (stop! g) (group-tasks g))])
      (for-each reap! tasks)
      (when (group-failure g) (raise (car (group-failure g))))))
  (define-syntax with-scope
    (syntax-rules ()
      [(_ (id) body more ...)
       (let ([id (make-scope)])
         (dynamic-wind void (lambda () body more ...) (lambda () (shutdown! id))))]))

  (define (now)
    (let ([t (current-time 'time-monotonic)])
      (+ (* (time-second t) 1000000000) (time-nanosecond t))))
  (define (deadline ms)
    (unless (or (not ms) (and (fixnum? ms) (>= ms 0)))
      (error 'channels "timeout must be nonnegative milliseconds or #f" ms))
    (and ms (+ (now) (* ms 1000000))))
  (define (await! end)
    (if end
        (let ([n (- end (now))])
          (when (> n 0)
            (condition-wait changed lock
              (make-time 'time-duration (modulo n 1000000000) (quotient n 1000000000)))))
        (condition-wait changed lock)))

  ;; A select shares a single ticket among all its receive queues. Once
  ;; committed, competing senders skip the ticket even before unlinking.
  (define-record-type ticket
    (fields group end data (mutable answer)))
  (define (outcome t)
    (or (ticket-answer t)
        (and (stopped? (ticket-group t)) cancelled)
        (and (ticket-end t) (>= (now) (ticket-end t)) timed-out)))
  (define (wait! t)
    (or (outcome t) (begin (await! (ticket-end t)) (wait! t))))
  (define (resolve! t answer)
    (ticket-answer-set! t answer)
    (notify!))
  (define (first-live q) (find (lambda (t) (not (outcome t))) q))

  (define-record-type channel
    (fields buffer (mutable head) (mutable size) (mutable senders) (mutable readers)
            (mutable closed?) (mutable hooks)))
  (define create
    (case-lambda
      [() (create 0)]
      [(capacity)
       (unless (and (fixnum? capacity) (>= capacity 0))
         (error 'create "expected a nonnegative buffer capacity" capacity))
       (make-channel (make-vector capacity) 0 0 '() '() #f '())]))
  (define (room? c) (< (channel-size c) (vector-length (channel-buffer c))))
  (define (enqueue! c value)
    (let ([v (channel-buffer c)])
      (vector-set! v (modulo (+ (channel-head c) (channel-size c)) (vector-length v)) value)
      (channel-size-set! c (+ 1 (channel-size c)))))
  (define (dispatch! hooks)
    (for-each (lambda (entry) ((car entry))) hooks))
  (define (on-ready! c wake!)
    (unless (procedure? wake!) (error 'on-ready! "expected a wake procedure"))
    (let* ([hook (list wake!)]
           [remove! (lambda ()
                      (with-mutex lock
                        (channel-hooks-set! c (remq hook (channel-hooks c)))))]
           [ready? (with-mutex lock
                     (channel-hooks-set! c (cons hook (channel-hooks c)))
                     (or (channel-closed? c) (> (channel-size c) 0)
                         (first-live (channel-senders c))))])
      (guard (e [else (remove!) (raise e)])
        (when ready? (wake!)))
      remove!))
  (define (close-channel! c)
    (if (channel-closed? c) '()
        (begin
          (channel-closed?-set! c #t)
          (for-each (lambda (t) (unless (outcome t) (resolve! t closed))) (channel-senders c))
          (for-each (lambda (t) (unless (outcome t) (resolve! t (cons c closed)))) (channel-readers c))
          (channel-hooks c))))
  (define (close! c)
    (dispatch! (with-mutex lock (close-channel! c))))

  (define (offer! c value)
    (let ([reader (first-live (channel-readers c))])
      (cond [reader (resolve! reader (cons c value)) '()]
            [(room? c) (enqueue! c value) (channel-hooks c)]
            [else #f])))
  (define send!
    (case-lambda
      [(c x) (send! c x #f)]
      [(c x ms)
       (message! x)
       (let* ([end (deadline ms)] [pending #f]
              [result
               (with-mutex lock
                 (cond [(stopped? (current)) cancelled]
                       [(channel-closed? c) closed]
                       [(offer! c x)]
                       [(eqv? ms 0) timed-out]
                       [else
                        (set! pending (make-ticket (current) end x #f))
                        (channel-senders-set! c (append (channel-senders c) (list pending)))
                        (channel-hooks c)]))])
         (cond [(status? result) result]
               [pending
                (dynamic-wind void
                  (lambda () (dispatch! result) (with-mutex lock (wait! pending)))
                  (lambda ()
                    (with-mutex lock
                      (channel-senders-set! c (remq pending (channel-senders c))))))]
               [else (dispatch! result) #t]))]))

  (define (take! c)
    (let ([sender (first-live (channel-senders c))])
      (cond [(positive? (channel-size c))
             (let* ([v (channel-buffer c)] [i (channel-head c)] [x (vector-ref v i)])
               (vector-set! v i #f)
               (channel-head-set! c (modulo (+ i 1) (vector-length v)))
               (channel-size-set! c (- (channel-size c) 1))
               (when sender (enqueue! c (ticket-data sender)) (resolve! sender #t))
               (cons c x))]
            [sender (resolve! sender #t) (cons c (ticket-data sender))]
            [(channel-closed? c) (cons c closed)]
            [else #f])))
  (define cursor 0)
  (define (choose! sources ms)
    (unless (and (for-all channel? sources) (let distinct ([rest sources])
                  (or (null? rest)
                      (and (not (memq (car rest) (cdr rest))) (distinct (cdr rest))))))
      (error 'select "expected distinct channels" sources))
    (let ([end (deadline ms)])
      (with-mutex lock
        (let ([i (modulo cursor (length sources))])
          (when (pair? (cdr sources)) (set! cursor (+ i 1)))
          (cond [(stopped? (current)) cancelled]
                [(exists take! (list-tail sources i))]
                [(and (> i 0) (exists take! (list-head sources i)))]
                [(eqv? ms 0) timed-out]
                [else
                 (let ([t (make-ticket (current) end #f #f)])
                   (for-each
                     (lambda (c) (channel-readers-set! c (append (channel-readers c) (list t))))
                     sources)
                   (let ([answer (wait! t)])
                     (for-each
                       (lambda (c) (channel-readers-set! c (remq t (channel-readers c)))) sources)
                     answer))])))))
  (define receive!
    (case-lambda
      [(c) (receive! c #f)]
      [(c ms) (let ([x (choose! (list c) ms)]) (if (pair? x) (cdr x) x))]))

  ;; Receive guards are syntax local to select. A colon prefix or a
  ;; binding named receive in application code must not change parsing.
  (define-syntax select
    (lambda (form)
      (define (expand arms timeout default)
        (syntax-case arms ()
          [([(op source id) first body ...] ...)
           (and (pair? (syntax->datum arms))
                (for-all (lambda (s) (eq? s 'receive)) (syntax->datum #'(op ...)))
                (for-all identifier? (syntax->list #'(id ...))))
           (with-syntax ([(port ...) (generate-temporaries #'(source ...))]
                         [ms timeout] [fallback default])
             #'(let* ([port source] ...)
                 (let ([winner (choose! (list port ...) ms)])
                   (cond [(timed-out? winner) fallback]
                         [(cancelled? winner) winner]
                         [(eq? port (car winner))
                          (let ([id (cdr winner)]) first body ...)] ...))))]
          [_ (syntax-violation 'select "expected [(receive channel name) expression ...] clauses" form)]))
      (syntax-case form ()
        [(_ arm ... [(op ms) body more ...])
         (eq? (syntax->datum #'op) 'timeout)
         (expand #'(arm ...) #'ms #'(begin body more ...))]
        [(_ arm ...) (expand #'(arm ...) #'#f #'timed-out)])))

  (define (pipeline g input capacity transform . rest)
    (unless (and (channel? input) (for-all procedure? (cons transform rest)))
      (error 'pipeline "expected a channel and stage procedures"))
    (fold-left
      (lambda (in f)
        (let ([out (create capacity)])
          (launch g
            (lambda ()
              (let loop ()
                (let ([x (receive! in)])
                  (unless (status? x)
                    (when (eq? #t (send! out (f x))) (loop))))))
            (lambda () (close! out)))
          out))
      input (cons transform rest)))

  ;; A slow subscriber applies backpressure to the whole topic. A failed
  ;; publish never delivers to a subset, so retrying cannot duplicate data.
  (define-record-type (broker new-broker broker?)
    (fields (mutable subscriptions)))
  (define (bus) (new-broker '()))
  (define (subscribe! b topic capacity)
    (unless (and (fixnum? capacity) (positive? capacity))
      (error 'subscribe! "subscriptions need a positive buffer capacity"))
    (let ([c (create capacity)])
      (with-mutex lock
        (broker-subscriptions-set! b (cons (cons topic c) (broker-subscriptions b))))
      c))
  (define (unsubscribe! b c)
    (dispatch!
      (with-mutex lock
        (let ([entry (find (lambda (x) (eq? (cdr x) c)) (broker-subscriptions b))])
          (if entry
              (begin
                (broker-subscriptions-set! b (remq entry (broker-subscriptions b)))
                (close-channel! c))
              '())))))
  (define (publish! b topic value)
    (message! value)
    (let ([hooks
           (with-mutex lock
             (let ([targets
                    (map cdr
                      (filter (lambda (entry)
                                (and (equal? topic (car entry)) (not (channel-closed? (cdr entry)))))
                              (broker-subscriptions b)))])
               (and (for-all room? targets)
                    (apply append (map (lambda (c) (offer! c value)) targets)))))])
      (and hooks (begin (dispatch! hooks) #t)))))
