(in-package #:mq-backend-amqp)

(defclass amqp-backend (mq-protocol:mq-backend)
  ((connection :initarg :connection :accessor amqp-backend-connection
               :initform nil)
   (channel :initarg :channel :accessor amqp-backend-channel :initform 1)
   (owns-connection :initarg :owns-connection :initform nil
                    :reader %owns-connection-p)
   (dispatcher :initform nil :accessor %dispatcher
               :documentation "The dispatch thread SUBSCRIBE started (:DISPATCH :THREAD), or NIL.")
   (stop-requested :initform nil :accessor %stop-requested
                   :documentation "Set by AMQP-STOP-CONSUMING: the dispatch loop ends after the
delivery in hand.")
   (dispatch-error :initform nil :accessor amqp-backend-dispatch-error
                   :documentation "The error that stopped the dispatch thread (a handler error with
:ON-ERROR :SIGNAL, a lost connection), or NIL."))
  (:documentation
   "mq-protocol backend over an AMQP 0-9-1 connection. CONNECT-AMQP-BACKEND /
WITH-AMQP-BACKEND open one to a broker; MAKE-AMQP-BACKEND wraps a given
connection or stream (OCTET-PIPE in tests)."))

(defun make-amqp-backend (&key connection stream (channel 1))
  (make-instance 'amqp-backend
                 :connection (or connection
                                 (and stream
                                      (make-amqp-connection :stream stream
                                                            :channel channel)))
                 :channel channel))

(defun connect-amqp-backend (&rest args &key (channel 1) &allow-other-keys)
  "Open a connection to a broker (OPEN-AMQP-CONNECTION takes ARGS: :host
:port :user :password :vhost :tls :url :heartbeat ...) and return a backend
that owns it; CLOSE releases it."
  (make-instance 'amqp-backend
                 :connection (apply #'open-amqp-connection args)
                 :channel channel
                 :owns-connection t))

(defmacro with-amqp-backend ((var &rest args) &body body)
  "Bind VAR to (CONNECT-AMQP-BACKEND ,@ARGS) around BODY, then close the
connection (Connection.Close, socket released) however BODY exits."
  `(let ((,var (connect-amqp-backend ,@args)))
     (unwind-protect (progn ,@body)
       (close ,var))))

(defmethod close ((backend amqp-backend) &key abort)
  "Stop dispatching (AMQP-STOP-CONSUMING: the dispatch thread is joined),
then close the connection if the backend opened it. → T if it was open."
  (amqp-stop-consuming backend)
  (let ((conn (amqp-backend-connection backend)))
    (and conn (%owns-connection-p backend)
         (close-amqp-connection conn :abort abort))))

(defmethod mq-protocol:mq-backend-capabilities ((backend amqp-backend))
  (mq-protocol:make-mq-capabilities
   :publish-p t
   :subscribe-p t
   :poll-p t
   :ack-p t
   :nack-p t
   :transaction-p nil
   :delivery-semantics :at-least-once))

(defun %conn (backend)
  (or (amqp-backend-connection backend)
      (error 'mq-protocol:mq-connection-error
             :backend backend
             :message "amqp-backend has no connection")))

(defun %dest-string (destination)
  (cond
    ((null destination) "")
    ((stringp destination) destination)
    ((symbolp destination) (string-downcase (symbol-name destination)))
    (t (princ-to-string destination))))

(defun %destination-pair (destination message)
  "Exchange and routing key for a publish of MESSAGE to DESTINATION.
A destination given wins: (exchange . routing-key), or a queue name on the
default exchange. Only a NIL destination falls back to MESSAGE's own
exchange and topic, so a delivered message (whose Get-Ok / Deliver filled
both in) published to another queue goes to that queue, as in mq-protocol's
in-memory backend, mq-backend-kafka and pika. A cons headed by a keyword
((:queue . \"q\")) is neither: MQ-ERROR, rather than a routing key made of
its printed form."
  (cond
    ((and (consp destination) (keywordp (car destination)))
     (error 'mq-protocol:mq-error
            :message (format nil "AMQP destination ~S: give a queue name or ~
                                  (exchange . routing-key)"
                             destination)))
    ((consp destination)
     (values (car destination) (cdr destination)))
    ((null destination)
     (values (or (mq-protocol:mq-message-exchange message) "")
             (or (mq-protocol:mq-message-topic message) "")))
    (t
     (values "" (%dest-string destination)))))

(defun %live-p (conn)
  "Does CONN own a socket (a broker on the other end that answers)?"
  (and (%connection-socket conn) t))

(defmacro %with-backend-connection ((conn backend) &body body)
  "Run BODY with CONN, under its lock. On a live connection, first read what
the broker already sent (%DRAIN-INCOMING: a broker Close of the backend's
channel is signalled now, before more requests go to it), tick the
heartbeat and make the backend's channel usable (%ENSURE-CHANNEL). A
closed connection signals MQ-CONNECTION-ERROR. This is one backend
operation: broker notifications read during it are signalled when it (or
the outermost one) is done, with the lock released (%WITH-NOTIFICATIONS)."
  `(let ((,conn (%conn ,backend)))
     (%with-notifications (,conn)
       (bt2:with-recursive-lock-held ((%connection-lock ,conn))
         (%check-open ,conn)
         (when (%live-p ,conn)
           (%drain-incoming ,conn (amqp-backend-channel ,backend))
           (amqp-heartbeat-tick ,conn)
           (%ensure-channel ,conn (amqp-backend-channel ,backend)))
         (%with-transport-errors ((%endpoint ,conn))
           ,@body)))))

(defun %body-frames (conn payload channel)
  "PAYLOAD split into body frames that fit the negotiated frame-max. A
frame-max that leaves no room for a body octet is an AMQP-FRAME-ERROR."
  (let* ((frame-max (amqp-connection-frame-max conn))
         (chunk (if (plusp frame-max) (- frame-max 8) (max 1 (length payload)))))
    (cond
      ((zerop (length payload)) '())
      ((not (plusp chunk))
       (error 'amqp-frame-error
              :message (format nil "frame-max ~D leaves no room for a body frame" frame-max)))
      (t
       (loop for start from 0 below (length payload) by chunk
             collect (encode-body-frame
                      (subseq payload start (min (length payload) (+ start chunk)))
                      :channel channel))))))

(defun %wait-while-blocked (conn channel)
  "While the broker holds CONN's publishers (Connection.Blocked) and CONN
has a BLOCKED-TIMEOUT, read what the broker sends (deliveries kept,
heartbeats sent and counted) until it sends Connection.Unblocked. Past the
timeout the socket is dropped and AMQP-BLOCKED-TIMEOUT signalled, as pika's
blocked_connection_timeout closes the connection. Without a timeout, or
not blocked: nothing. The caller holds the lock."
  (let ((timeout (amqp-connection-blocked-timeout conn)))
    (when (and timeout (amqp-connection-blocked conn) (%live-p conn))
      (let ((deadline (+ (get-internal-real-time)
                         (round (* timeout internal-time-units-per-second)))))
        (loop while (amqp-connection-blocked conn)
              do (let ((left (/ (- deadline (get-internal-real-time))
                                internal-time-units-per-second)))
                   (unless (plusp left)
                     (let ((reason (amqp-connection-blocked conn)))
                       (%drop-socket conn)
                       (error 'amqp-blocked-timeout
                              :message (format nil "~A: the broker kept the connection blocked~
                                                    ~@[ (~A)~] for ~,1F s (blocked-connection-timeout)"
                                               (%endpoint conn) (and (stringp reason) reason)
                                               timeout))))
                   (amqp-heartbeat-tick conn)
                   (when (%with-transport-errors ((%endpoint conn))
                           (%readable-within-p conn (min left 1/5)))
                     (%drain-incoming conn channel))))))))

(defun %publish-properties (msg properties persistent)
  "The content header properties of a publish: PROPERTIES (a plist of basic
properties, see +CONTENT-PROPERTIES+), :delivery-mode 2 when PERSISTENT,
then the message's headers and key (as correlation-id), which win. An
unknown property is an AMQP-FRAME-ERROR."
  (loop for (name nil) on properties by #'cddr
        unless (assoc name +content-properties+)
          do (error 'amqp-frame-error
                    :message (format nil "unknown content property ~S (one of ~{~S~^ ~})"
                                     name (mapcar #'first +content-properties+))))
  (append (and (mq-protocol:mq-message-headers msg)
               (list :headers (mq-protocol:mq-message-headers msg)))
          (and (mq-protocol:mq-message-key msg)
               (list :correlation-id
                     (princ-to-string (mq-protocol:mq-message-key msg))))
          (and persistent
               (not (getf properties :delivery-mode))
               (list :delivery-mode 2))
          properties))

(defmethod mq-protocol:publish ((backend amqp-backend) destination message
                                &key persistent properties)
  "Basic.Publish of MESSAGE (or a payload) to DESTINATION: a queue name on
the default exchange, or (exchange . routing-key). PERSISTENT sets
delivery-mode 2 (the broker keeps the message on a durable queue across a
restart); PROPERTIES is a plist of other basic properties (:content-type
:content-encoding :delivery-mode :priority :reply-to :expiration
:message-id :timestamp :type :user-id :app-id); the message's headers and
key (as correlation-id) are sent too. Every frame is encoded before any is
written, so a message the encoder refuses (a key over 255 octets, a header
with no field-table type, an unknown property) signals AMQP-FRAME-ERROR
with nothing sent, as pika does. A write cut short drops the connection:
half a publish on the wire would make the broker read the next request as
its content. A broker Close that came in before is signalled first (see
%WITH-BACKEND-CONNECTION), so a publish to a channel the broker closed
fails instead of being discarded. → the MQ-MESSAGE."
  (let* ((msg (if (mq-protocol:mq-message-p message)
                  message
                  (mq-protocol:make-mq-message :payload message)))
         (payload (mq-protocol:mq-message-payload msg))
         (channel (amqp-backend-channel backend))
         (frames (multiple-value-bind (exchange routing-key)
                     (%destination-pair destination msg)
                   (list* (encode-method-frame :basic-publish
                                               :channel channel
                                               :exchange (or exchange "")
                                               :routing-key (or routing-key "")
                                               :mandatory nil
                                               :immediate nil)
                          (encode-content-header
                           :class-id 60
                           :body-size (length payload)
                           :channel channel
                           :properties (%publish-properties msg properties persistent))
                          (%body-frames (%conn backend) payload channel)))))
    (%with-backend-connection (conn backend)
      (%wait-while-blocked conn channel)
      (%with-reply-guard (conn)
        (dolist (frame frames)
          (write-amqp-frame conn frame))))
    msg))

(defmethod mq-protocol:subscribe ((backend amqp-backend) destination handler &key
                                                                               (consumer-tag "") no-ack no-wait prefetch
                                                                               (dispatch :thread) (auto-ack t) (on-error :requeue))
  "Basic.Consume on queue DESTINATION. On a live connection the broker's
Consume-Ok is awaited (unless NO-WAIT) and its consumer tag kept; with
NO-WAIT and no CONSUMER-TAG the client picks the tag (cl-stack.ctag.N, never
reused on the connection), so every consumer's queue is known. Consumer
tags are channel-local: the consumer is recorded on the backend's channel,
until the broker cancels it, AMQP-UNSUBSCRIBE cancels it or the channel
closes. PREFETCH (a count) sends Basic.Qos first: the broker then has at
most that many unacked deliveries out on the channel (without it, RabbitMQ
pushes everything).

HANDLER (a function of one AMQP-DELIVERY) is called with each delivery,
oldest first, by AMQP-PROCESS-EVENTS. DISPATCH :THREAD (the default) starts
a dispatch thread for the backend that runs it (one per backend, ended by
AMQP-STOP-CONSUMING, AMQP-UNSUBSCRIBE of the last handler, or CLOSE);
:MANUAL leaves it to the caller (AMQP-PROCESS-EVENTS, AMQP-START-CONSUMING).
After the handler returns the delivery is acked (AUTO-ACK, unless the
handler acked or nacked it itself). A handler error is AMQP-HANDLER-ERROR,
with restarts REQUEUE-DELIVERY, REJECT-DELIVERY and SKIP-DELIVERY; when no
handler of it picks one, ON-ERROR does: :REQUEUE (nack, requeue), :REJECT
(nack, no requeue: dead-lettered or dropped) or :SIGNAL (the error goes on,
out of AMQP-PROCESS-EVENTS; a dispatch thread stops and keeps it in
AMQP-BACKEND-DISPATCH-ERROR). With NO-ACK nothing is settled.

A NIL HANDLER is a pull consumer: its deliveries are handed out by
POLL-MESSAGES of DESTINATION on the backend's channel. → MQ-SUBSCRIPTION."
  (check-type handler (or null function symbol))
  (check-type dispatch (member :thread :manual))
  (check-type on-error (member :requeue :reject :signal))
  (let ((tag consumer-tag)
        (queue (%dest-string destination))
        (channel (amqp-backend-channel backend))
        (subscription nil))
    (%with-backend-connection (conn backend)
      (when prefetch
        (check-type prefetch (integer 0 65535))
        (let ((qos (list :channel channel :prefetch-size 0 :prefetch-count prefetch :global nil)))
          (if (%live-p conn)
              (apply #'amqp-rpc conn :basic-qos '(:basic-qos-ok) qos)
              (apply #'write-amqp-method conn :basic-qos qos))))
      (when (and no-wait (or (null tag) (string= tag "")))
        (setf tag (format nil "cl-stack.ctag.~D" (incf (%consumer-count conn)))))
      (let ((args (list :channel channel
                        :queue queue
                        :consumer-tag (or tag "")
                        :no-local nil
                        :no-ack no-ack
                        :exclusive nil
                        :no-wait no-wait)))
        (if (and (%live-p conn) (not no-wait))
            (setf tag (getf (amqp-method-arguments
                             (apply #'amqp-rpc conn :basic-consume '(:basic-consume-ok) args))
                            :consumer-tag))
            (apply #'write-amqp-method conn :basic-consume args))
        (setf subscription (make-instance 'mq-protocol:mq-subscription
                                          :destination destination
                                          :handler handler
                                          :tag tag))
        (when (and tag (string/= tag ""))
          (%forget-consumer conn channel tag)
          (push (cons tag queue) (%consumer-queues conn channel))
          (when no-ack
            (push tag (%no-ack-consumers conn channel)))
          (when handler
            (push (cons tag (%make-consumer subscription auto-ack on-error))
                  (%cs-handlers (%channel-state conn channel)))
            (when (eq dispatch :thread)
              (%ensure-dispatcher backend))))))
    subscription))

(defun amqp-declare-queue (backend queue &key passive durable exclusive auto-delete
                                   arguments)
  "Queue.Declare, waiting for Declare-Ok (pika queue_declare). QUEUE \"\" lets
the broker name it. → (values queue-name message-count consumer-count)."
  (%with-backend-connection (conn backend)
                            (let ((args (amqp-method-arguments
                                         (amqp-rpc conn :queue-declare '(:queue-declare-ok)
                                                        :channel (amqp-backend-channel backend)
                                                        :reserved-1 0 :queue (%dest-string queue) :passive passive
                                                        :durable durable :exclusive exclusive :auto-delete auto-delete
                                                        :no-wait nil :arguments arguments))))
                              (values (getf args :queue) (getf args :message-count) (getf args :consumer-count)))))

(defun amqp-declare-exchange (backend exchange &key (type "direct") passive durable
                                      auto-delete internal arguments)
  "Exchange.Declare, waiting for Declare-Ok. → EXCHANGE."
  (%with-backend-connection (conn backend)
                            (amqp-rpc conn :exchange-declare '(:exchange-declare-ok)
                                           :channel (amqp-backend-channel backend)
                                           :reserved-1 0 :exchange exchange :type type :passive passive
                                           :durable durable :auto-delete auto-delete :internal internal
                                           :no-wait nil :arguments arguments))
  exchange)

(defun amqp-bind-queue (backend queue exchange &key (routing-key "") arguments)
  "Queue.Bind, waiting for Bind-Ok. → QUEUE."
  (%with-backend-connection (conn backend)
                            (amqp-rpc conn :queue-bind '(:queue-bind-ok)
                                           :channel (amqp-backend-channel backend)
                                           :reserved-1 0 :queue (%dest-string queue) :exchange exchange
                                           :routing-key routing-key :no-wait nil :arguments arguments))
  queue)

(defun %basic-get (backend conn queue)
  "One Basic.Get on BACKEND's channel. → an AMQP-DELIVERY, or NIL when the
queue is empty. The Get-Ok and its content frames are one reply
(%WITH-REPLY-GUARD), read with the channel awaited, so a broker Close of
another channel in between is recorded for that channel, not taken for
this request's answer."
  (let ((channel (amqp-backend-channel backend)))
    (%with-reply-guard (conn)
      (let ((reply (amqp-rpc conn :basic-get '(:basic-get-ok :basic-get-empty)
                                  :channel channel
                                  :reserved-1 0 :queue queue :no-ack nil)))
        (when (eq :basic-get-ok (amqp-method-name reply))
          (multiple-value-bind (properties body)
              (let ((*awaited-channel* channel))
                (%read-content conn channel))
            (%delivery-message conn channel reply properties body :queue queue)))))))

(defun %given-tag (message)
  (if (integerp message) message (mq-protocol:mq-message-delivery-tag message)))

(defun %highest-unsettled (unsettled limit)
  "The highest tag in the UNSETTLED set at or below LIMIT (NIL: any). NIL
when there is none."
  (let ((top nil))
    (maphash (lambda (tag v)
               (declare (ignore v))
               (when (and (or (null limit) (<= tag limit))
                          (or (null top) (> tag top)))
                 (setf top tag)))
             unsettled)
    top))

(defun %outstanding-tag (conn channel message multiple)
  "What acks or nacks MESSAGE on CONN's CHANNEL. MESSAGE is an
AMQP-DELIVERY, another MQ-MESSAGE that carries the tag of one (a copy), or
an integer tag that CONN handed out (tag 0 with MULTIPLE is %SETTLE's, see
%EVERY-HANDED-OUT). → (values wire-tag tag NIL), TAG being the highest
delivery it settles (offset included), or (values NIL NIL reason) when
MESSAGE is not outstanding on CHANNEL (see AMQP-STALE-DELIVERY).
A multiple ack settles every unsettled delivery up to its tag; it is sent
with the highest of them, never with a tag already settled (the broker
would close the channel). A tag above every tag handed out is sent as
given (deliveries read by other means), but not with MULTIPLE: that would
settle deliveries still in the socket, which no one has seen (MQ-ERROR).
The caller holds the connection lock."
  (let* ((state (%channel-state conn channel))
         (offset (%cs-offset state))
         (unsettled (%cs-unsettled state))
         (tag (%given-tag message))
         (delivery (and (typep message 'amqp-delivery) message))
         (settled (and delivery (%delivery-settled delivery))))
    (cond
      ((and delivery (not (eq conn (%delivery-connection delivery))))
       (values nil nil :other-connection))
      ((and delivery (not (eql channel (%delivery-channel delivery))))
       (values nil nil :other-channel))
      ((eq settled :no-ack) (values nil nil :no-ack))
      (settled (values nil nil :settled))
      ((not (and (integerp tag) (plusp tag)))
       (error 'mq-protocol:mq-error
              :message (format nil "~S has no delivery tag to ack or nack" message)))
      ((<= tag offset) (values nil nil :channel-closed))
      ((and multiple (> tag (%cs-max-tag state)))
       (error 'mq-protocol:mq-error
              :message (format nil "a multiple ack / nack up to delivery ~D, above every ~
                                    delivery handed out (~D), would settle deliveries not ~
                                    read yet"
                               tag (%cs-max-tag state))))
      ((> tag (%cs-max-tag state)) (values (- tag offset) tag nil))
      (multiple
       (let ((top (%highest-unsettled unsettled tag)))
         (if top
             (values (- top offset) top nil)
             (values nil nil :settled))))
      ((gethash tag unsettled) (values (- tag offset) tag nil))
      (t (values nil nil :settled)))))

(defun %check-multiple (conn channel tag)
  "A multiple ack or nack up to TAG settles every delivery up to it on
CHANNEL, those read but not handed out yet included: kept for a poll, or
fetched by a poll that has not returned them yet. Refuse it while there is
one: it would be acked before anyone saw it."
  (let ((unseen (count-if (lambda (m)
                            (and (eql channel (%delivery-channel m))
                                 (<= (mq-protocol:mq-message-delivery-tag m) tag)))
                          (append (%pending-deliveries conn) (%handing-out conn)))))
    (when (plusp unseen)
      (error 'mq-protocol:mq-error
             :message (format nil "a multiple ack / nack up to delivery ~D would settle ~D ~
                                   delivered message~:P not handed out yet; poll them first ~
                                   or ack one by one"
                              tag unseen)))))

(defun %every-handed-out (conn channel)
  "What an ack or nack of every delivery (tag 0, multiple) settles on CONN's
CHANNEL: the deliveries handed out that the broker still waits for, and no
other. → (values through singles): THROUGH, the highest of them below every
delivery read but not handed out yet (kept for a poll, or fetched by a poll
that has not returned), is settled with one multiple ack; SINGLES, those
above such a delivery, one by one, so it is not covered. Both NIL when there
is nothing to settle. Deliveries still in the socket have higher tags than
any read, so they are never covered either."
  (let* ((unseen (loop for m in (append (%pending-deliveries conn) (%handing-out conn))
                       when (eql channel (%delivery-channel m))
                         collect (mq-protocol:mq-message-delivery-tag m)))
         (lowest-unseen (and unseen (reduce #'min unseen)))
         (through nil)
         (singles '()))
    (maphash (lambda (tag v)
               (declare (ignore v))
               (cond
                 ((member tag unseen))
                 ((or (null lowest-unseen) (< tag lowest-unseen))
                  (when (or (null through) (> tag through))
                    (setf through tag)))
                 (t (push tag singles))))
             (%cs-unsettled (%channel-state conn channel)))
    (values through (sort singles #'<))))

(defun %settle (backend message method &rest fields &key multiple &allow-other-keys)
  "Send METHOD (:BASIC-ACK or :BASIC-NACK) with FIELDS for MESSAGE on
BACKEND's channel (%OUTSTANDING-TAG), and mark what it settles. Tag 0 with
MULTIPLE is every delivery handed out (%EVERY-HANDED-OUT), never one not
handed out yet. When MESSAGE is not outstanding there nothing is sent and
AMQP-STALE-DELIVERY is signalled, outside the connection lock, with restart
CONTINUE (send nothing, → NIL). → MESSAGE."
  (let ((reason nil)
        (channel (amqp-backend-channel backend)))
    (%with-backend-connection (conn backend)
      (let* ((state (%channel-state conn channel))
             (unsettled (%cs-unsettled state))
             (offset (%cs-offset state)))
        (flet ((send (tag &key (multiple multiple))
                 ;; The first :MULTIPLE in the plist is the one encoded.
                 (apply #'write-amqp-method conn method
                        :channel channel :delivery-tag (- tag offset) :multiple multiple
                        fields)
                 (if multiple
                     (dolist (done (loop for k being the hash-keys of unsettled
                                         when (<= k tag) collect k))
                       (remhash done unsettled))
                     (remhash tag unsettled))))
          (if (and multiple (eql 0 (%given-tag message)))
              (multiple-value-bind (through singles) (%every-handed-out conn channel)
                (if (or through singles)
                    (progn
                      (when through (send through))
                      (dolist (tag singles) (send tag :multiple nil)))
                    (setf reason :settled)))
              (multiple-value-bind (wire tag why) (%outstanding-tag conn channel message multiple)
                (declare (ignore wire))
                (cond
                  (why (setf reason why))
                  (t
                   (when multiple
                     (%check-multiple conn channel tag))
                   (send tag)
                   (when (typep message 'amqp-delivery)
                     (setf (%delivery-settled message)
                           (if (eq method :basic-ack) :ack :nack))))))))))
    (if reason
        (restart-case (error 'amqp-stale-delivery :backend backend
                                                  :delivery-tag (%given-tag message)
                                                  :reason reason)
          (continue ()
            :report "Send nothing for this delivery."
            nil))
        message)))

(defun %take-pending (conn queue n &optional (channel (amqp-connection-channel conn)))
  "Remove and return up to N delivered messages of QUEUE on CHANNEL from
CONN's pending list, oldest first. Messages of other queues or channels
stay, and so do those of a consumer with a handler (AMQP-PROCESS-EVENTS
dispatches them); messages whose channel closed since are dropped (the
broker requeued them). The caller holds the connection lock."
  (let ((taken '()) (kept '()))
    (dolist (msg (%pending-deliveries conn))
      (cond
        ((%retired-p conn msg))
        ((and (< (length taken) n)
              (eql channel (%delivery-channel msg))
              (not (%handled-consumer conn msg))
              (equal queue (%delivery-queue conn msg)))
         (push msg taken))
        (t (push msg kept))))
    (setf (%pending-deliveries conn) (nreverse kept))
    (nreverse taken)))

(defun %hold-back (conn messages)
  "Put MESSAGES, fetched but not handed out, back at the head of CONN's
pending list, so the next poll of their queue returns them first. Those
whose channel closed meanwhile are dropped: the broker requeued them."
  (when messages
    (bt2:with-recursive-lock-held ((%connection-lock conn))
      (setf (%pending-deliveries conn)
            (append (remove-if (lambda (m) (%retired-p conn m)) messages)
                    (%pending-deliveries conn))))))

(defmethod mq-protocol:poll-messages ((backend amqp-backend) destination
                                      &key (n 1) timeout)
  "Up to N messages from queue DESTINATION (acknowledge them with ACK /
NACK). Messages already delivered to this connection for DESTINATION on
the backend's channel (to a consumer on it, see SUBSCRIBE) come first,
then Basic.Get. Messages of other queues stay for polls of those queues.
With TIMEOUT (seconds) an empty queue is retried until a message arrives or
the time is up; without it one attempt is made. Broker notifications read
meanwhile are signalled before the messages are returned. Until they are
returned the messages are not handed out: from the moment they are taken
(under the connection lock) a multiple ack on any thread does not cover
them, and if a handler unwinds, or the poll fails half way, they are kept
for the next poll of DESTINATION, not lost."
  (check-type n (integer 1))
  (let* ((queue (%dest-string destination))
         (channel (amqp-backend-channel backend))
         (conn (%conn backend))
         (deadline (and timeout
                        (+ (get-internal-real-time)
                           (round (* timeout internal-time-units-per-second)))))
         (out '())
         (handed-out nil))
    (flet ((take (messages)
             ;; Under the connection lock: in OUT and in %HANDING-OUT at once.
             (setf out (append out messages)
                   (%handing-out conn) (append messages (%handing-out conn)))))
      (unwind-protect
          (progn
            (let ((*amqp-operation-depth* (1+ *amqp-operation-depth*)))
              (loop
                (%with-backend-connection (conn backend)
                  (unless (%live-p conn)
                    (error 'mq-protocol:mq-error
                           :backend backend
                           :message "poll-messages needs a broker: open the backend with :host or :url"))
                  (take (%take-pending conn queue (- n (length out)) channel))
                  (loop while (< (length out) n)
                        do (let ((msg (%basic-get backend conn queue)))
                             (if msg
                                 (take (list msg))
                                 (return)))))
                (when (or out
                          (null deadline)
                          (>= (get-internal-real-time) deadline))
                  (return))
                (sleep (min 0.05 (/ (max 0 (- deadline (get-internal-real-time)))
                                    internal-time-units-per-second)))))
            (when (zerop *amqp-operation-depth*)
              (%signal-notifications conn))
            (setf handed-out t)
            out)
        (bt2:with-recursive-lock-held ((%connection-lock conn))
          (setf (%handing-out conn)
                (remove-if (lambda (m) (member m out)) (%handing-out conn))))
        (unless handed-out
          (%hold-back conn out))))))

(defmethod mq-protocol:ack ((backend amqp-backend) message &key multiple)
  "Basic.Ack of MESSAGE (an AMQP-DELIVERY, a copy of one, or an integer tag
this connection handed out; MULTIPLE: every delivery up to it, 0 for all).
A delivery that is not outstanding on the open channel (its channel closed
since, it was acked or nacked already, or it came from another connection)
is never sent: AMQP-STALE-DELIVERY, restart CONTINUE. → MESSAGE (NIL when
skipped)."
  (%settle backend message :basic-ack :multiple multiple))

(defmethod mq-protocol:nack ((backend amqp-backend) message &key (requeue t) multiple)
  "Basic.Nack of MESSAGE (REQUEUE: put it back), with ACK's rules for which
deliveries are sent. → MESSAGE (NIL when skipped)."
  (%settle backend message :basic-nack :multiple multiple :requeue requeue))
