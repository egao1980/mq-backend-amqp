(in-package #:mq-backend-amqp/tests)

;;; 2026-12-17 review: #22 nested field tables, #23 sizes from the broker,
;;; #24 publish properties and the TLS error type. Scripted broker only.

(defun %nested-array-table (depth)
  "A field table (\"k\" → DEPTH nested A arrays) as octets, built by hand."
  (let ((inner (make-array 0 :element-type '(unsigned-byte 8))))
    (dotimes (i depth)
      (setf inner (concatenate '(vector (unsigned-byte 8))
                               (vector (char-code #\A))
                               (binary-protocol:pack "!I" (length inner))
                               inner)))
    (let ((body (concatenate '(vector (unsigned-byte 8)) #(1 107) inner)))
      (concatenate '(vector (unsigned-byte 8))
                   (binary-protocol:pack "!I" (length body)) body))))

(defun %nested-vector (depth)
  (let ((v (vector 1)))
    (dotimes (i (1- depth) v)
      (setf v (vector v)))))

(defmacro %within ((seconds) &body body)
  "BODY, or :TIMED-OUT after SECONDS."
  `(let* ((result :timed-out)
          (thread (bt2:make-thread (lambda () (setf result (progn ,@body)))
                                   :name "review-1217 bounded")))
     (loop repeat (* 100 ,seconds)
           while (bt2:thread-alive-p thread)
           do (sleep 0.01))
     (when (bt2:thread-alive-p thread)
       (bt2:destroy-thread thread))
     result))

(defun %condition-of (thunk)
  (handler-case (progn (funcall thunk) nil)
    (serious-condition (e) e)))

;;; #22

(deftest a-deeply-nested-field-table-is-a-frame-error
  (let ((e (%within (10)
             (%condition-of (lambda () (%read-table (%nested-array-table 1000)))))))
    (ok (typep e 'mq-backend-amqp::amqp-frame-error)
        (format nil "1000 nested arrays → amqp-frame-error (got ~S)" e))
    (ok (and (typep e 'condition) (search "nested" (princ-to-string e)))))
  (testing "nested tables, not only arrays"
    (let ((table '(("k" . 1))))
      (dotimes (i 100) (setf table (list (cons "k" table))))
      (ok (signals (%read-table (%table-octets table))
                   'mq-backend-amqp::amqp-frame-error))))
  (testing "16 deep still decodes"
    (let ((v (%nested-vector 16)))
      (ok (equalp (list (cons "k" v)) (%read-table (%table-octets (list (cons "k" v)))))))))

(deftest a-field-array-may-not-run-past-its-table
  ;; Table of 7 octets: key "k", an A array that declares 20 octets; the
  ;; frame goes on after the table, so nothing is truncated.
  (let ((octets (concatenate '(vector (unsigned-byte 8))
                             #(0 0 0 7 1 107 65 0 0 0 20)
                             (make-array 40 :element-type '(unsigned-byte 8)
                                            :initial-element 86))))
    (ok (signals (%read-table octets) 'mq-backend-amqp::amqp-frame-error)))
  (testing "a table length past the end of the frame"
    (ok (signals (%read-table #(0 0 1 0 1 107 86))
                 'mq-backend-amqp::amqp-frame-error))))

;;; #23

(defun %header-frame (channel body-size &optional properties)
  (mq-backend-amqp:encode-content-header :class-id 60 :channel channel
                                         :body-size body-size :properties properties))

(defun %scripted-octets (&rest parts)
  (apply #'concatenate '(vector (unsigned-byte 8)) parts))

(deftest a-body-size-over-the-maximum-is-refused-before-allocation
  (multiple-value-bind (conn out) (%scripted (%header-frame 1 (expt 2 40)))
    (declare (ignore out))
    (let ((e (%within (10) (%condition-of (lambda () (mq-backend-amqp::%read-content conn))))))
      (ok (typep e 'mq-backend-amqp::amqp-frame-error)
          (format nil "2^40 octets → amqp-frame-error (got ~S)" e))
      (ok (mq-backend-amqp:amqp-connection-closed-p conn) "the connection is dropped")))
  (testing ":max-message-size is the connection's limit"
    (let ((conn (mq-backend-amqp:make-amqp-connection
                 :stream (make-two-way-stream
                          (flexi-streams:make-in-memory-input-stream (%header-frame 1 101))
                          (flexi-streams:make-in-memory-output-stream))
                 :max-message-size 100)))
      (ok (= 100 (mq-backend-amqp:amqp-connection-max-message-size conn)))
      (ok (signals (mq-backend-amqp::%read-content conn) 'mq-backend-amqp::amqp-frame-error)))
    (let ((conn (mq-backend-amqp:make-amqp-connection
                 :stream (make-two-way-stream
                          (flexi-streams:make-in-memory-input-stream
                           (%scripted-octets (%header-frame 1 100)
                                             (mq-backend-amqp:encode-body-frame
                                              (make-array 100 :element-type '(unsigned-byte 8)
                                                              :initial-element 5)
                                              :channel 1)))
                          (flexi-streams:make-in-memory-output-stream))
                 :max-message-size 100)))
      (ok (= 100 (length (nth-value 1 (mq-backend-amqp::%read-content conn))))
          "at the limit: read")))
  (testing "the default is 16 MiB"
    (ok (= (* 16 1024 1024)
           (mq-backend-amqp:amqp-connection-max-message-size (%scripted #()))))))

(deftest body-frames-must-match-the-header
  (testing "a body frame on another channel"
    (let ((conn (%scripted (%scripted-octets (%header-frame 1 3)
                                             (mq-backend-amqp:encode-body-frame #(1 2 3) :channel 2)))))
      (ok (signals (mq-backend-amqp::%read-content conn 1) 'mq-backend-amqp::amqp-frame-error))))
  (testing "a header on another channel"
    (let ((conn (%scripted (%scripted-octets (%header-frame 2 3)
                                             (mq-backend-amqp:encode-body-frame #(1 2 3) :channel 2)))))
      (ok (signals (mq-backend-amqp::%read-content conn 1) 'mq-backend-amqp::amqp-frame-error))))
  (testing "more body than the header declared"
    (let ((conn (%scripted (%scripted-octets (%header-frame 1 3)
                                             (mq-backend-amqp:encode-body-frame #(1 2 3 4) :channel 1)))))
      (ok (signals (mq-backend-amqp::%read-content conn 1) 'mq-backend-amqp::amqp-frame-error)))))

(deftest a-tune-frame-max-under-4096-fails-the-handshake
  (let ((hello (list (list :connection-start 0 :version-major 0 :version-minor 9
                           :server-properties '(("product" . "RabbitMQ"))
                           :mechanisms "PLAIN" :locales "en_US")
                     (list :connection-tune 0 :channel-max 2047 :frame-max 8 :heartbeat 0))))
    (let ((conn (%scripted (apply #'%frames hello))))
      (ok (signals (%handshake conn) 'mq-backend-amqp:amqp-transport-error))))
  (testing "publish on a tiny frame-max fails instead of looping"
    (let* ((conn (%scripted #() :frame-max 8))
           (e (%within (10)
                (%condition-of
                 (lambda ()
                   (mq-protocol:publish (mq-backend-amqp:make-amqp-backend :connection conn) "q"
                                        (mq-protocol:make-mq-message :payload "hello")))))))
      (ok (typep e 'mq-protocol:mq-error) (format nil "got ~S" e)))))

;;; #24

(defun %written-header (out)
  (let* ((octets (flexi-streams:get-output-stream-sequence out))
         (start 0))
    (loop while (< start (length octets))
          do (let ((frame (mq-backend-amqp:decode-frame octets :start start)))
               (when (= 2 (mq-backend-amqp:amqp-frame-type frame))
                 (return (mq-backend-amqp:decode-content-header frame)))
               (incf start (mq-backend-amqp:frame-size octets :start start))))))

(deftest publish-sets-delivery-mode-and-properties
  (multiple-value-bind (conn out) (%scripted #())
    (mq-protocol:publish (mq-backend-amqp:make-amqp-backend :connection conn) "q"
                         (mq-protocol:make-mq-message :payload "x") :persistent t)
    (let ((header (%written-header out)))
      (ok (eql 2 (getf (getf header :properties) :delivery-mode)) ":persistent t → delivery-mode 2")))
  (multiple-value-bind (conn out) (%scripted #())
    (mq-protocol:publish (mq-backend-amqp:make-amqp-backend :connection conn) "q"
                         (mq-protocol:make-mq-message :payload "x" :key "c1")
                         :properties '(:content-type "application/json" :reply-to "r"
                                       :message-id "m1" :expiration "60000"))
    (let ((props (getf (%written-header out) :properties)))
      (ok (equal "application/json" (getf props :content-type)))
      (ok (equal "r" (getf props :reply-to)))
      (ok (equal "m1" (getf props :message-id)))
      (ok (equal "60000" (getf props :expiration)))
      (ok (equal "c1" (getf props :correlation-id)) "the key is still the correlation-id")
      (ok (null (getf props :delivery-mode)) "transient unless asked")))
  (testing "an unknown property is refused before anything is sent"
    (multiple-value-bind (conn out) (%scripted #())
      (ok (signals (mq-protocol:publish (mq-backend-amqp:make-amqp-backend :connection conn) "q" "x"
                                        :properties '(:no-such-property 1))
                   'mq-protocol:mq-error))
      (ok (zerop (length (flexi-streams:get-output-stream-sequence out)))))))

(deftest a-delivery-keeps-its-properties
  (let* ((input (%scripted-octets
                 (mq-backend-amqp:encode-method-frame :basic-get-ok :channel 1 :delivery-tag 1
                                                      :redelivered nil :exchange "" :routing-key "q"
                                                      :message-count 0)
                 (%header-frame 1 2 '(:delivery-mode 2 :content-type "text/plain" :reply-to "r"))
                 (mq-backend-amqp:encode-body-frame #(104 105) :channel 1)))
         (conn (%scripted input))
         (m (mq-backend-amqp::%basic-get (mq-backend-amqp:make-amqp-backend :connection conn) conn "q")))
    (ok (typep m 'mq-backend-amqp:amqp-delivery))
    (let ((props (mq-backend-amqp:amqp-delivery-properties m)))
      (ok (eql 2 (getf props :delivery-mode)))
      (ok (equal "text/plain" (getf props :content-type)))
      (ok (equal "r" (getf props :reply-to))))))

(deftest no-cl+ssl-internals-in-the-source
  (let ((dir (merge-pathnames "src/" (asdf:system-source-directory "mq-backend-amqp"))))
    (dolist (file (directory (merge-pathnames "*.lisp" dir)))
      (let ((text (uiop:read-file-string file)))
        (ok (null (search "cl+ssl::" text))
            (format nil "~A names no cl+ssl internal" (file-namestring file)))))))
