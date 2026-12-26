(in-package #:mq-backend-amqp/tests)

;;; #5: SUBSCRIBE with a handler delivers to it. AMQP-PROCESS-EVENTS reads
;;; what the broker sent and calls each handled consumer's handler, then
;;; acks (AUTO-ACK). A handler error is AMQP-HANDLER-ERROR with restarts
;;; REQUEUE-DELIVERY / REJECT-DELIVERY / SKIP-DELIVERY; the subscription's
;;; ON-ERROR picks one when no handler does. :DISPATCH :THREAD runs the loop
;;; on a thread of the backend; AMQP-UNSUBSCRIBE / CLOSE stop it. A NIL
;;; handler is a pull consumer: POLL-MESSAGES hands its deliveries out.

(defun %dispatch-script (&rest texts)
  "Basic.Deliver frames to consumer ctag, wire tags 1.., bodies TEXTS."
  (apply #'%frames (loop for text in texts
                         for tag from 1
                         append (%deliver "ctag" tag text))))

(defun %settlements (out)
  "Basic.Ack / Basic.Nack written to OUT, as (name wire-tag requeue)."
  (loop for (nil nil m) in (%written out)
        when (and m (member (mq-backend-amqp:amqp-method-name m) '(:basic-ack :basic-nack)))
          collect (let ((args (mq-backend-amqp:amqp-method-arguments m)))
                    (list (mq-backend-amqp:amqp-method-name m)
                          (getf args :delivery-tag)
                          (getf args :requeue)))))

(defun %manual-consumer (conn handler &rest args)
  "A backend on CONN with consumer ctag on q, dispatched by hand."
  (let ((b (mq-backend-amqp:make-amqp-backend :connection conn)))
    (apply #'mq-protocol:subscribe b "q" handler :consumer-tag "ctag" :dispatch :manual args)
    b))

(deftest process-events-calls-the-handler-and-acks
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "m1" "m2"))
    (let* ((got '())
           (b (%manual-consumer conn (lambda (m) (push (%text m) got)))))
      (%written out)
      (ok (eql 2 (mq-backend-amqp:amqp-process-events b :timeout 1)) "two dispatched")
      (ok (equal '("m1" "m2") (reverse got)) (format nil "in order (got ~S)" (reverse got)))
      (let ((sent (%settlements out)))
        (ok (equal '((:basic-ack 1 nil) (:basic-ack 2 nil)) sent)
            (format nil "each acked after its handler (got ~S)" sent)))
      (ok (eql 0 (mq-backend-amqp:amqp-process-events b :timeout 0)) "nothing left"))))

(deftest process-events-leaves-a-handler-ack-alone
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "m1"))
    (let ((b nil))
      (setf b (%manual-consumer conn (lambda (m) (mq-protocol:nack b m :requeue nil))))
      (%written out)
      (mq-backend-amqp:amqp-process-events b :timeout 1)
      (ok (equal '((:basic-nack 1 nil)) (%settlements out))
          "the handler's own nack, no ack after it"))))

(deftest process-events-without-auto-ack-sends-nothing
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "m1"))
    (let ((b (%manual-consumer conn (lambda (m) (declare (ignore m))) :auto-ack nil)))
      (%written out)
      (mq-backend-amqp:amqp-process-events b :timeout 1)
      (ok (null (%settlements out)) "left to the caller"))))

(deftest process-events-no-ack-consumer-is-not-acked
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "m1"))
    (let* ((got 0)
           (b (%manual-consumer conn (lambda (m) (declare (ignore m)) (incf got)) :no-ack t)))
      (%written out)
      (mq-backend-amqp:amqp-process-events b :timeout 1)
      (ok (eql 1 got) "dispatched")
      (ok (null (%settlements out)) "the broker waits for no ack"))))

(deftest-parametrize handler-errors-follow-on-error
    ((on-error expected)
     (:requeue '((:basic-nack 1 t)))
     (:reject '((:basic-nack 1 nil))))
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "bad"))
    (let* ((seen nil)
           (b (%manual-consumer conn (lambda (m) (declare (ignore m)) (error "boom"))
                                :on-error on-error)))
      (%written out)
      (handler-bind ((mq-backend-amqp:amqp-handler-warning
                       (lambda (c) (setf seen c) (muffle-warning c))))
        (ok (eql 1 (handler-case (mq-backend-amqp:amqp-process-events b :timeout 1)
                     (error (e) e)))
            "an outer HANDLER-CASE for ERROR sees nothing"))
      (ok (typep seen 'mq-backend-amqp:amqp-handler-warning) "warned")
      (ok (and seen (eq on-error (mq-backend-amqp:amqp-handler-warning-action seen))))
      (ok (and seen (search "boom" (princ-to-string (mq-backend-amqp:amqp-handler-error-cause seen))))
          "the cause is the handler's error")
      (ok (and seen (equal "bad" (%text (mq-backend-amqp:amqp-handler-error-delivery seen)))))
      (let ((sent (%settlements out)))
        (ok (equal expected sent)
            (format nil "~S settles with ~S (got ~S)" on-error expected sent))))))

(deftest a-warning-handler-can-pick-the-restart
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "bad"))
    (let ((b (%manual-consumer conn (lambda (m) (declare (ignore m)) (error "boom")))))
      (%written out)
      (handler-bind ((mq-backend-amqp:amqp-handler-warning #'mq-backend-amqp:reject-delivery))
        (mq-backend-amqp:amqp-process-events b :timeout 1))
      (ok (equal '((:basic-nack 1 nil)) (%settlements out)) "rejected, not requeued"))))

(deftest-parametrize a-restart-overrides-on-error
    ((restart expected)
     ('mq-backend-amqp:reject-delivery '((:basic-nack 1 nil)))
     ('mq-backend-amqp:requeue-delivery '((:basic-nack 1 t)))
     ('mq-backend-amqp:skip-delivery '()))
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "bad"))
    (let ((b (%manual-consumer conn (lambda (m) (declare (ignore m)) (error "boom"))
                               :on-error :signal)))
      (%written out)
      (handler-bind ((mq-backend-amqp:amqp-handler-error
                       (lambda (c) (funcall restart c))))
        (mq-backend-amqp:amqp-process-events b :timeout 1))
      (let ((sent (%settlements out)))
        (ok (equal expected sent)
            (format nil "~S -> ~S (got ~S)" restart expected sent))))))

(deftest on-error-signal-is-an-error
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "bad"))
    (declare (ignore out))
    (let ((b (%manual-consumer conn (lambda (m) (declare (ignore m)) (error "boom"))
                               :on-error :signal)))
      (ok (signals (mq-backend-amqp:amqp-process-events b :timeout 1)
                   'mq-backend-amqp:amqp-handler-error)))))

(deftest a-pull-consumer-is-not-dispatched
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "m1"))
    (declare (ignore out))
    (let ((b (%manual-consumer conn nil)))
      (ok (eql 0 (mq-backend-amqp:amqp-process-events b :timeout 0.2)) "nothing dispatched")
      (ok (equal '("m1") (mapcar #'%text (mq-backend-amqp::%pending-deliveries conn)))
          "kept for POLL-MESSAGES"))))

(deftest a-broker-close-read-by-dispatch-goes-to-the-next-operation
  (multiple-value-bind (conn out) (%scripted (%frames (%close-406)))
    (declare (ignore out))
    (let ((b (%manual-consumer conn (lambda (m) (declare (ignore m))))))
      (ok (eql 0 (handler-case (mq-backend-amqp:amqp-process-events b :timeout 0.1)
                   (error (e) e)))
          "the dispatch does not signal it")
      (let ((e (handler-case (progn (mq-backend-amqp:amqp-declare-queue b "q2") nil)
                 (mq-backend-amqp:amqp-channel-closed (e) e))))
        (ok (and e (eql 406 (mq-backend-amqp:amqp-reply-code e)))
            "the next operation on the channel reports the 406")))))

(deftest a-dispatch-thread-delivers-and-stops
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "m1" "m2"))
    (declare (ignore out))
    (let* ((got '())
           (lock (bt2:make-lock))
           (b (mq-backend-amqp:make-amqp-backend :connection conn))
           (sub (mq-protocol:subscribe b "q" (lambda (m) (bt2:with-lock-held (lock) (push (%text m) got)))
                                       :consumer-tag "ctag"))
           (thread (mq-backend-amqp::%dispatcher b)))
      (ok (bt2:threadp thread) "SUBSCRIBE started a dispatch thread")
      (loop repeat 100 until (= 2 (length got)) do (sleep 0.02))
      (ok (equal '("m1" "m2") (reverse got)) (format nil "delivered without a poll (got ~S)" (reverse got)))
      (ok (eq t (mq-protocol:unsubscribe b sub)))
      (ok (and (bt2:threadp thread) (not (bt2:thread-alive-p thread)))
          "UNSUBSCRIBE of the last handler joins the thread")
      (ok (null (mq-backend-amqp::%dispatcher b))))))

(deftest close-joins-the-dispatch-thread
  (multiple-value-bind (conn out) (%scripted (%dispatch-script))
    (declare (ignore out))
    (let ((b (mq-backend-amqp:make-amqp-backend :connection conn)))
      (mq-protocol:subscribe b "q" (lambda (m) (declare (ignore m))) :consumer-tag "ctag")
      (let ((thread (mq-backend-amqp::%dispatcher b)))
        (close b)
        (ok (and (bt2:threadp thread) (not (bt2:thread-alive-p thread)))
            "CLOSE stops and joins it")))))

(deftest a-failing-dispatch-thread-records-its-error
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "bad"))
    (declare (ignore out))
    (let ((b (mq-backend-amqp:make-amqp-backend :connection conn)))
      (mq-protocol:subscribe b "q" (lambda (m) (declare (ignore m)) (error "boom"))
                             :consumer-tag "ctag" :on-error :signal)
      (let ((thread (mq-backend-amqp::%dispatcher b)))
        (ok (bt2:threadp thread) "a dispatch thread")
        (loop repeat 100 while (and (bt2:threadp thread) (bt2:thread-alive-p thread))
              do (sleep 0.02))
        (ok (and (bt2:threadp thread) (not (bt2:thread-alive-p thread))) "the thread stopped")
        (ok (typep (mq-backend-amqp:amqp-backend-dispatch-error b) 'mq-backend-amqp:amqp-handler-error)
            "its error is kept on the backend")))))

(deftest unsubscribe-sends-basic-cancel-and-requeues-what-was-not-dispatched
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "m1"))
    (let* ((b (mq-backend-amqp:make-amqp-backend :connection conn))
           (sub (mq-protocol:subscribe b "q" (lambda (m) (declare (ignore m)))
                                       :consumer-tag "ctag" :dispatch :manual)))
      ;; m1 is read (by some other operation) but not dispatched yet.
      (mq-backend-amqp::%drain-incoming conn 1)
      (%written out)
      (ok (eq t (mq-protocol:unsubscribe b sub)))
      (let ((written (%written out)))
        (ok (equal "ctag" (getf (%args written :basic-cancel) :consumer-tag)) "Basic.Cancel ctag")
        (ok (equal '((:basic-nack 1 t))
                   (loop for (nil nil m) in written
                         when (and m (eq :basic-nack (mq-backend-amqp:amqp-method-name m)))
                           collect (let ((a (mq-backend-amqp:amqp-method-arguments m)))
                                     (list :basic-nack (getf a :delivery-tag) (getf a :requeue)))))
            "m1 goes back to the queue"))
      (ok (eql 0 (mq-backend-amqp:amqp-process-events b :timeout 0)) "nothing to dispatch after")
      (ok (null (mq-protocol:unsubscribe b sub)) "a second UNSUBSCRIBE is NIL")
      (ok (null (%written out)) "and sends nothing"))))

(deftest unsubscribe-returns-the-no-ack-deliveries-not-dispatched
  (multiple-value-bind (conn out) (%scripted (%dispatch-script "m1"))
    (declare (ignore out))
    (let* ((b (mq-backend-amqp:make-amqp-backend :connection conn))
           (sub (mq-protocol:subscribe b "q" (lambda (m) (declare (ignore m)))
                                       :consumer-tag "ctag" :dispatch :manual :no-ack t)))
      (mq-backend-amqp::%drain-incoming conn 1)
      (multiple-value-bind (active undispatched) (mq-protocol:unsubscribe b sub)
        (ok (eq t active))
        (ok (equal '("m1") (mapcar #'%text undispatched)))))))

(deftest a-dispatch-thread-on-a-socket-delivers-while-others-publish
  ;; A fake broker on 127.0.0.1 (heartbeat-test.lisp): the dispatch thread
  ;; waits on the real socket, and a publish from this thread is not held
  ;; up by it.
  (let ((seen '()))
    (multiple-value-bind (port thread)
        (%serve-once
         (lambda (srv socket)
           (declare (ignore socket))
           (%fake-handshake srv :heartbeat 0)
           (%client-method srv)         ; Basic.Consume
           (%send srv '(:basic-consume-ok 1 :consumer-tag "ctag"))
           (apply #'%send srv (append (%deliver "ctag" 1 "m1") (%deliver "ctag" 2 "m2")))
           (loop for frame = (mq-backend-amqp:read-amqp-frame srv)
                 for method = (and (= 1 (mq-backend-amqp:amqp-frame-type frame))
                                   (mq-backend-amqp:amqp-method-name
                                    (mq-backend-amqp:decode-method
                                     (mq-backend-amqp:amqp-frame-payload frame))))
                 when method do (push method seen)
                 until (eq method :connection-close))
           (%send srv '(:connection-close-ok 0))))
      (let* ((got '())
             (lock (bt2:make-lock))
             (b (mq-backend-amqp:connect-amqp-backend :host "127.0.0.1" :port port :heartbeat 0)))
        (unwind-protect
             (progn
               (mq-protocol:subscribe b "q" (lambda (m) (bt2:with-lock-held (lock) (push (%text m) got))))
               (%wait-for (lambda () (= 2 (length got))))
               (ok (equal '("m1" "m2") (reverse got))
                   (format nil "pushed to the handler (got ~S)" (reverse got)))
               (let ((start (get-internal-real-time)))
                 (mq-protocol:publish b "q" (mq-protocol:make-mq-message :payload "p1"))
                 (ok (< (%seconds-since start) 0.5)
                     (format nil "a publish meanwhile is not held up (~,2F s)" (%seconds-since start)))))
          (close b))
        (bt2:join-thread thread)
        (ok (= 2 (count :basic-ack seen)) (format nil "both acked (broker saw ~S)" (reverse seen)))
        (ok (member :basic-publish seen) "the publish reached the broker")))))

;;; --- live (RabbitMQ) ----------------------------------------------------------

(defun %wait-for (thunk &key (seconds 5))
  (loop with end = (+ (get-internal-real-time) (* seconds internal-time-units-per-second))
        until (or (funcall thunk) (> (get-internal-real-time) end))
        do (sleep 0.05))
  (funcall thunk))

(deftest live-subscribe-pushes-to-the-handler
  (with-broker ()
    (let ((q (%queue-name "push")) (got '()) (lock (bt2:make-lock)))
      (let ((b (%live)))
        (unwind-protect
             (progn
               (mq-backend-amqp:amqp-declare-queue b q)
               (mq-protocol:subscribe b q (lambda (m) (bt2:with-lock-held (lock) (push (%text m) got))))
               (let ((pub (%live)))
                 (unwind-protect
                      (dolist (text '("a" "b" "c"))
                        (mq-protocol:publish pub q (mq-protocol:make-mq-message :payload text)))
                   (close pub)))
               (%wait-for (lambda () (= 3 (length got))))
               (ok (equal '("a" "b" "c") (reverse got))
                   (format nil "the handler got all three, no poll (got ~S)" (reverse got))))
          (close b)))
      (ok (null (%drain-queue q :timeout 0.5)) "all three were acked"))))

(deftest live-a-failing-handler-requeues
  (with-broker ()
    (let ((q (%queue-name "requeue")) (seen '()) (lock (bt2:make-lock)))
      (let ((b (%live)))
        (unwind-protect
             (progn
               (mq-backend-amqp:amqp-declare-queue b q)
               (mq-protocol:subscribe b q
                                        (lambda (m)
                                          (bt2:with-lock-held (lock)
                                            (push (mq-protocol:mq-message-redelivered-p m) seen))
                                          (unless (mq-protocol:mq-message-redelivered-p m)
                                            (error "first try fails"))))
               (mq-protocol:publish b q (mq-protocol:make-mq-message :payload "x"))
               (%wait-for (lambda () (= 2 (length seen))))
               (ok (equal '(nil t) (reverse seen))
                   (format nil "nacked with requeue, then redelivered (got ~S)" (reverse seen))))
          (close b))))))

(deftest live-unsubscribe-stops-dispatch
  (with-broker ()
    (let ((q (%queue-name "unsub")) (got 0))
      (let ((b (%live)))
        (unwind-protect
             (let ((sub (progn (mq-backend-amqp:amqp-declare-queue b q)
                               (mq-protocol:subscribe b q (lambda (m) (declare (ignore m)) (incf got))))))
               (ok (eq t (mq-protocol:unsubscribe b sub)))
               (ok (null (mq-backend-amqp::%dispatcher b)) "no dispatch thread")
               (mq-protocol:publish b q (mq-protocol:make-mq-message :payload "later"))
               (let ((polled (mq-protocol:poll-messages b q :timeout 2)))
                 (ok (equal '("later") (mapcar #'%text polled))
                     "the message stays in the queue for a poll")
                 (ok (zerop got) "the handler is not called")
                 (when polled (mq-protocol:ack b (first polled)))))
          (close b))))))
