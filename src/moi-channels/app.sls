(library (moi-channels app)
  (export listen)
  (import (chezscheme) (only (moi async) watch)
          (only (moi-channels) on-ready! receive! closed? timed-out?))

  ;; Wake is safe on the producer thread. No worker waits for the next
  ;; message. Map values to application events only on the owner thread.
  (define listen
    (case-lambda
      [(key channel event) (listen key channel event void)]
      [(key channel event stop!)
       (unless (and (procedure? event) (procedure? stop!))
         (error 'listen "expected an event constructor and optional cleanup"))
       (watch key
         (lambda (wake!)
           (let ([detach! (on-ready! channel wake!)])
             (values
               (lambda ()
                 (let ([x (receive! channel 0)])
                   (cond [(timed-out? x) #f]
                         [(closed? x) (eof-object)]
                         [else (event x)])))
               (lambda () (detach!) (stop!))))))])))
