(in-package #:mq-backend-amqp)

;;; Push delivery for SUBSCRIBE (pika: basic_consume(on_message_callback)
;;; + process_data_events / start_consuming). Every Basic.Deliver is read
;;; into the connection's pending list, whoever reads it; those of a
;;; consumer with a handler are taken from there by AMQP-PROCESS-EVENTS and
;;; dispatched with no lock held, so a handler may publish, ack or nack.

(defparameter *dispatch-slice* 1/10
  "Seconds a dispatch loop waits for the broker at a time: how soon it sees
AMQP-STOP-CONSUMING, and deliveries another thread's operation read.")

(defvar *consuming* nil
  "True inside a dispatch loop (AMQP-START-CONSUMING, the dispatch thread),
which AMQP-STOP-CONSUMING ends after the delivery in hand.")

(defstruct (%consumer (:constructor %make-consumer (subscription auto-ack on-error)))
  "A consumer whose deliveries go to its handler: the MQ-SUBSCRIPTION, and
what is done after the handler (see SUBSCRIBE)."
  subscription
  auto-ack
  on-error)

(define-condition amqp-handler-error (mq-protocol:mq-error)
  ((cause :initarg :cause :reader amqp-handler-error-cause)
   (delivery :initarg :delivery :reader amqp-handler-error-delivery)
   (subscription :initarg :subscription :reader amqp-handler-error-subscription))
  (:report (lambda (c s)
             (format s "AMQP consumer ~S: the handler failed on delivery ~@[~D~]: ~A"
                     (mq-protocol:mq-subscription-tag (amqp-handler-error-subscription c))
                     (mq-protocol:mq-message-delivery-tag (amqp-handler-error-delivery c))
                     (amqp-handler-error-cause c))))
  (:documentation "A subscription's handler signalled CAUSE (an ERROR) on
DELIVERY, and its ON-ERROR is :SIGNAL. Signalled with ERROR from inside the
handler's dynamic extent, so a backtrace still shows the handler, with
restarts REQUEUE-DELIVERY (Basic.Nack, requeue), REJECT-DELIVERY
(Basic.Nack, no requeue) and SKIP-DELIVERY (settle nothing). Unhandled, it
leaves AMQP-PROCESS-EVENTS (a dispatch thread stops and keeps it in
AMQP-BACKEND-DISPATCH-ERROR). The :REQUEUE and :REJECT policies WARN an
AMQP-HANDLER-WARNING instead."))

(define-condition amqp-handler-warning (warning)
  ((cause :initarg :cause :reader amqp-handler-error-cause)
   (delivery :initarg :delivery :reader amqp-handler-error-delivery)
   (subscription :initarg :subscription :reader amqp-handler-error-subscription)
   (action :initarg :action :reader amqp-handler-warning-action))
  (:report (lambda (c s)
             (format s "AMQP consumer ~S: the handler failed on delivery ~@[~D~] (~A): ~A"
                     (mq-protocol:mq-subscription-tag (amqp-handler-error-subscription c))
                     (mq-protocol:mq-message-delivery-tag (amqp-handler-error-delivery c))
                     (if (eq :reject (amqp-handler-warning-action c)) "rejected" "requeued")
                     (amqp-handler-error-cause c))))
  (:documentation "WARNed when a handler fails and its subscription's
ON-ERROR is :REQUEUE or :REJECT (ACTION): the delivery is settled that way
after it, unless a handler of the warning invokes REQUEUE-DELIVERY,
REJECT-DELIVERY or SKIP-DELIVERY first. A warning, so an outer
HANDLER-CASE for ERROR does not end the dispatch; MUFFLE-WARNING silences
it."))

(defun requeue-delivery (&optional condition)
  "Invoke restart REQUEUE-DELIVERY (for CONDITION, when given), if there is one."
  (let ((restart (find-restart 'requeue-delivery condition)))
    (when restart (invoke-restart restart))))

(defun reject-delivery (&optional condition)
  "Invoke restart REJECT-DELIVERY (for CONDITION, when given), if there is one."
  (let ((restart (find-restart 'reject-delivery condition)))
    (when restart (invoke-restart restart))))

(defun skip-delivery (&optional condition)
  "Invoke restart SKIP-DELIVERY (for CONDITION, when given), if there is one."
  (let ((restart (find-restart 'skip-delivery condition)))
    (when restart (invoke-restart restart))))

(defun %handled-consumer (conn message)
  "The %CONSUMER that MESSAGE (a delivery on CONN) is dispatched to, or NIL."
  (and (typep message 'amqp-delivery)
       (amqp-delivery-consumer-tag message)
       (cdr (assoc (amqp-delivery-consumer-tag message)
                   (%cs-handlers (%channel-state conn (%delivery-channel message)))
                   :test #'equal))))

(defun %has-handlers-p (backend)
  (let ((conn (amqp-backend-connection backend)))
    (and conn
         (bt2:with-recursive-lock-held ((%connection-lock conn))
           (and (%cs-handlers (%channel-state conn (amqp-backend-channel backend))) t)))))

(defun %take-dispatchable (conn channel)
  "Remove from CONN's pending list the deliveries on CHANNEL of consumers
with a handler, oldest first. → ((delivery . %consumer) ...). Retired ones
are dropped (the broker requeued them). The caller holds the lock."
  (let ((taken '()) (kept '()))
    (dolist (msg (%pending-deliveries conn))
      (let ((consumer (and (eql channel (%delivery-channel msg))
                           (%handled-consumer conn msg))))
        (cond
          ((%retired-p conn msg))
          (consumer (push (cons msg consumer) taken))
          (t (push msg kept)))))
    (when taken
      (setf (%pending-deliveries conn) (nreverse kept)))
    (nreverse taken)))

(defun %release (conn messages)
  "MESSAGES, taken for dispatch, were not dispatched: no longer being
handed out, and back at the head of the pending list (%HOLD-BACK)."
  (when messages
    (bt2:with-recursive-lock-held ((%connection-lock conn))
      (setf (%handing-out conn)
            (remove-if (lambda (m) (member m messages)) (%handing-out conn))))
    (%hold-back conn messages)))

(defun %collect (backend)
  "Read what the broker sent (a connection without a socket, a scripted
stream, is read here too), tick the heartbeat, and take the deliveries to
dispatch, marked as being handed out so a multiple ack does not cover them.
A broker Channel.Close read here is recorded, not signalled, and the channel
is not reopened: the next operation on it reports the close, as without a
dispatcher. Broker notifications are signalled before the deliveries are
returned; a handler that unwinds from one leaves them pending.
→ ((delivery . %consumer) ...)."
  (let ((conn (%conn backend))
        (channel (amqp-backend-channel backend))
        (batch '())
        (done nil))
    (unwind-protect
         (progn
           (let ((*amqp-operation-depth* (1+ *amqp-operation-depth*)))
             (bt2:with-recursive-lock-held ((%connection-lock conn))
               (%check-open conn)
               (let ((stream (amqp-connection-stream conn)))
                 (when (or (%live-p conn)
                           (and (streamp stream) (input-stream-p stream)))
                   ;; Awaiting channel 0: a Close of any channel is recorded.
                   (%drain-incoming conn 0)))
               (when (%live-p conn)
                 (amqp-heartbeat-tick conn))
               (setf batch (%take-dispatchable conn channel))
               (setf (%handing-out conn) (append (mapcar #'car batch) (%handing-out conn)))))
           (when (zerop *amqp-operation-depth*)
             (%signal-notifications conn))
           (setf done t)
           batch)
      (unless done
        (%release conn (mapcar #'car batch))))))

(defun %settle-quietly (backend delivery function &rest args)
  "ACK or NACK DELIVERY; one no longer outstanding (its channel closed, the
broker requeued it) is skipped (AMQP-STALE-DELIVERY, CONTINUE)."
  (handler-bind ((amqp-stale-delivery #'continue))
    (apply function backend delivery args)))

(defun %dispatch-one (backend delivery consumer)
  "Call DELIVERY's handler, then settle it (see SUBSCRIBE). → the outcome:
:ACKED, :HANDLED (the handler settled it, or nothing to settle), :REQUEUED,
:REJECTED or :SKIPPED."
  (let ((sub (%consumer-subscription consumer)))
    (flet ((open-p () (null (%delivery-settled delivery))))
      (block dispatch
        (restart-case
            (handler-bind
                ((error (lambda (e)
                          (let ((info (list :cause e :delivery delivery :subscription sub)))
                            (ecase (%consumer-on-error consumer)
                              (:signal
                               (apply #'error 'amqp-handler-error
                                      :backend backend :message "handler error" info))
                              (:requeue
                               (apply #'warn 'amqp-handler-warning :action :requeue info)
                               (requeue-delivery))
                              (:reject
                               (apply #'warn 'amqp-handler-warning :action :reject info)
                               (reject-delivery)))))))
              (funcall (mq-protocol:mq-subscription-handler sub) delivery))
          (requeue-delivery ()
            :report "Nack the delivery and put it back on its queue."
            (when (open-p)
              (%settle-quietly backend delivery #'mq-protocol:nack :requeue t))
            (return-from dispatch :requeued))
          (reject-delivery ()
            :report "Nack the delivery without requeue (dead-letter or drop it)."
            (when (open-p)
              (%settle-quietly backend delivery #'mq-protocol:nack :requeue nil))
            (return-from dispatch :rejected))
          (skip-delivery ()
            :report "Settle nothing: leave the delivery unacked."
            (return-from dispatch :skipped)))
        (cond
          ((and (%consumer-auto-ack consumer) (open-p))
           (%settle-quietly backend delivery #'mq-protocol:ack)
           :acked)
          (t :handled))))))

(defun %dispatch-batch (backend batch)
  "Dispatch BATCH ((delivery . %consumer) ...) in order. A delivery stops
being handed out as its handler gets it. What is left when the dispatch
unwinds, or AMQP-STOP-CONSUMING asks it to end, is kept for the next one.
→ how many were dispatched."
  (let ((conn (%conn backend))
        (left batch)
        (count 0))
    (unwind-protect
         (loop while (and left (not (and *consuming* (%stop-requested backend))))
               do (destructuring-bind (delivery . consumer) (pop left)
                    (bt2:with-recursive-lock-held ((%connection-lock conn))
                      (setf (%handing-out conn) (remove delivery (%handing-out conn))))
                    (%dispatch-one backend delivery consumer)
                    (incf count)))
      (%release conn (mapcar #'car left)))
    count))

(defun %wait-input (conn seconds)
  "Wait at most SECONDS for the broker to send something. Plain TCP waits
on the socket (IO-SOCKET:WAIT-READABLE) without the connection lock, so
other threads publish meanwhile. A TLS stream is polled under the lock in
short steps (OpenSSL state is not shared across threads), and other streams
just sleep. → true when there is input."
  (let ((stream (amqp-connection-stream conn)))
    (cond
      ((amqp-connection-closed-p conn) t)
      ((typep stream 'io-socket:deadline-stream)
       ;; A closed or failing socket: the next operation reports it.
       (handler-case (io-socket:wait-readable stream :timeout seconds)
         (error () t)))
      ((or (bt2:with-recursive-lock-held ((%connection-lock conn))
             (and (%live-p conn)
                  (not (amqp-connection-closed-p conn))
                  (handler-case (%readable-within-p conn (min seconds 1/50))
                    (error () t))))
           (progn (bt2:thread-yield)
                  (sleep (min seconds 1/100))
                  nil))))))

(defun amqp-process-events (backend &key (timeout 0))
  "Read what the broker sent on BACKEND's connection and dispatch the
deliveries of its channel's consumers that have a handler (SUBSCRIBE),
oldest first, each settled after its handler. Waits up to TIMEOUT seconds
for the first delivery; heartbeats are sent meanwhile. Deliveries of pull
consumers (NIL handler) stay for POLL-MESSAGES. → how many were
dispatched. pika: connection.process_data_events(time_limit)."
  (check-type timeout (real 0))
  (let ((conn (%conn backend))
        (deadline (+ (get-internal-real-time)
                     (round (* timeout internal-time-units-per-second)))))
    (loop
      (let ((batch (%collect backend)))
        (when batch
          (return (%dispatch-batch backend batch))))
      (let ((left (/ (- deadline (get-internal-real-time)) internal-time-units-per-second)))
        (when (or (not (plusp left)) (and *consuming* (%stop-requested backend)))
          (return 0))
        (%wait-input conn (min left *dispatch-slice*))))))

(defun amqp-start-consuming (backend)
  "Dispatch deliveries on this thread (AMQP-PROCESS-EVENTS) until
AMQP-STOP-CONSUMING, or until no consumer with a handler is left on the
backend's channel. → how many were dispatched. pika: start_consuming."
  (setf (%stop-requested backend) nil)
  (let ((*consuming* t))
    (loop with total = 0
          until (or (%stop-requested backend) (not (%has-handlers-p backend)))
          do (incf total (amqp-process-events backend :timeout *dispatch-slice*))
          finally (return total))))

(defun %dispatch-loop (backend)
  "The dispatch thread's body: AMQP-PROCESS-EVENTS until stopped or no
handler is left. An error ends it, kept in AMQP-BACKEND-DISPATCH-ERROR
(unless the backend was being stopped)."
  (let ((conn (%conn backend))
        (*consuming* t))
    (flet ((finish-p ()
             (bt2:with-recursive-lock-held ((%connection-lock conn))
               (when (or (%stop-requested backend) (not (%has-handlers-p backend)))
                 (setf (%dispatcher backend) nil)
                 t))))
      (handler-case
          (loop until (finish-p)
                do (amqp-process-events backend :timeout *dispatch-slice*))
        (serious-condition (e)
          ;; Not only ERRORs: a STORAGE-CONDITION (stack or heap) ends the
          ;; thread too, and is kept like an error.
          (bt2:with-recursive-lock-held ((%connection-lock conn))
            (unless (%stop-requested backend)
              (setf (amqp-backend-dispatch-error backend) e))
            (setf (%dispatcher backend) nil)))))))

(defun %ensure-dispatcher (backend)
  "Start BACKEND's dispatch thread unless it runs. The caller has just added
a handler."
  (let ((conn (%conn backend)))
    (bt2:with-recursive-lock-held ((%connection-lock conn))
      (unless (%dispatcher backend)
        (setf (%stop-requested backend) nil
              (amqp-backend-dispatch-error backend) nil
              (%dispatcher backend)
              (bt2:make-thread (lambda () (%dispatch-loop backend))
                               :name (format nil "amqp-dispatch ~A ch~D"
                                             (%endpoint conn) (amqp-backend-channel backend))))))))

(defun %join-dispatcher (thread)
  (when (and thread (not (eq thread (bt2:current-thread))))
    (handler-case (bt2:join-thread thread)
      (error () nil))))

(defun amqp-stop-consuming (backend)
  "Stop dispatching on BACKEND: AMQP-START-CONSUMING returns, and the
dispatch thread ends and is joined (not when called from it, as from a
handler: it ends after that handler). Deliveries not dispatched yet stay
pending; a later SUBSCRIBE with a handler starts dispatching again. → T if
a dispatch thread was running."
  (let* ((conn (amqp-backend-connection backend))
         (thread (if conn
                     (bt2:with-recursive-lock-held ((%connection-lock conn))
                       (setf (%stop-requested backend) t)
                       (%dispatcher backend))
                     (progn (setf (%stop-requested backend) t) nil))))
    (%join-dispatcher thread)
    (and thread t)))

(defun amqp-unsubscribe (backend subscription)
  "Cancel the consumer of SUBSCRIPTION (an MQ-SUBSCRIPTION or a consumer
tag) on BACKEND's channel: Basic.Cancel, waiting for Cancel-Ok on a live
connection. Its handler is no longer called. Deliveries the client read
for it but did not dispatch are nacked with requeue, those of a no-ack
consumer returned (pika's basic_cancel does both); a pull consumer's stay
for POLL-MESSAGES. When no handler is left on the channel the dispatch
thread ends and is joined. → the no-ack deliveries not dispatched, and
whether the consumer was active. MQ-PROTOCOL:UNSUBSCRIBE is the portable
call."
  (let ((tag (if (stringp subscription)
                 subscription
                 (mq-protocol:mq-subscription-tag subscription)))
        (channel (amqp-backend-channel backend))
        (active nil)
        (undispatched '()))
    (%with-backend-connection (conn backend)
      (let ((handled (assoc tag (%cs-handlers (%channel-state conn channel)) :test #'equal))
            (consuming (assoc tag (%consumer-queues conn channel) :test #'equal)))
        (setf active (and (or handled consuming) t))
        (when consuming
          (if (%live-p conn)
              (amqp-rpc conn :basic-cancel '(:basic-cancel-ok)
                             :channel channel :consumer-tag tag :no-wait nil)
              (write-amqp-method conn :basic-cancel
                                 :channel channel :consumer-tag tag :no-wait nil)))
        (when handled
          (let ((kept '()))
            (dolist (msg (%pending-deliveries conn))
              (if (and (eql channel (%delivery-channel msg))
                       (equal tag (amqp-delivery-consumer-tag msg))
                       (not (%retired-p conn msg)))
                  (push msg undispatched)
                  (push msg kept)))
            (setf (%pending-deliveries conn) (nreverse kept)
                  undispatched (nreverse undispatched))))
        (%forget-consumer conn channel tag)))
    (let ((no-ack '()))
      (dolist (msg undispatched)
        (if (eq :no-ack (%delivery-settled msg))
            (push msg no-ack)
            (%settle-quietly backend msg #'mq-protocol:nack :requeue t)))
      (unless (%has-handlers-p backend)
        (%join-dispatcher (%dispatcher backend)))
      (values (nreverse no-ack) active))))

(defmethod mq-protocol:unsubscribe ((backend amqp-backend) subscription &key)
  "AMQP-UNSUBSCRIBE of SUBSCRIPTION (an MQ-SUBSCRIPTION or a consumer tag).
→ T, or NIL when it had no consumer on BACKEND's channel; second value: the
no-ack deliveries read and not dispatched."
  (multiple-value-bind (no-ack active) (amqp-unsubscribe backend subscription)
    (values active no-ack)))
