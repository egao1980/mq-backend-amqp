(in-package #:mq-backend-amqp/tests)

;;; amqps through cl-stack-ssl:make-tls-client-stream (#26), against a fake
;;; broker on 127.0.0.1 (%FAKE-HANDSHAKE, heartbeat-test.lisp) behind a cl+ssl
;;; server. tests/certs: server.crt (CN and SAN localhost, SAN IP
;;; 127.0.0.1; cl-stack-ssl's test certificate) and other-host.crt (SAN DNS
;;; db.example.org only), both self-signed, each its own CA file.

(defun %test-cert (name)
  (uiop:native-namestring
   (asdf:system-relative-pathname "mq-backend-amqp" (format nil "tests/certs/~A" name))))

(defun %serve-tls-cert (cert script)
  "A broker for one client over TLS with CERT (.crt / .key), or SCRIPT on the
raw socket stream when CERT is NIL. → (values port thread)."
  (let* ((listener (usocket:socket-listen "127.0.0.1" 0 :reuse-address t
                                                        :element-type '(unsigned-byte 8)))
         (port (usocket:get-local-port listener)))
    (values port
            (bt2:make-thread
             (lambda ()
               (unwind-protect
                    (let ((socket (usocket:socket-accept listener)))
                      (unwind-protect
                           (handler-case
                               (if cert
                                   (funcall script
                                            (mq-backend-amqp:make-amqp-connection
                                             :stream (cl+ssl:make-ssl-server-stream
                                                      (usocket:socket-stream socket)
                                                      :certificate (%test-cert (format nil "~A.crt" cert))
                                                      :key (%test-cert (format nil "~A.key" cert)))))
                                   (funcall script (usocket:socket-stream socket)))
                             (error () nil))
                        (ignore-errors (usocket:socket-close socket))))
                 (ignore-errors (usocket:socket-close listener))))
             :name "fake amqps broker"))))

(defun %amqps-connect (cert script &rest keys)
  "Connect over TLS with KEYS. → :CONNECTED, or the AMQP-TRANSPORT-ERROR."
  (multiple-value-bind (port thread) (%serve-tls-cert cert script)
    (prog1 (handler-case
               (let ((b (apply #'mq-backend-amqp:connect-amqp-backend
                               :host "127.0.0.1" :port port :tls t :heartbeat 0
                               :password "S3cr3t-pw!" :connect-timeout 5 keys)))
                 (close b :abort t)
                 :connected)
             (mq-backend-amqp:amqp-transport-error (e) e))
      (bt2:join-thread thread))))

(defun %handshake-script (srv)
  (%fake-handshake srv :heartbeat 0)
  (ignore-errors (loop (mq-backend-amqp:read-amqp-frame srv))))

(defun %transport-cause (result)
  (and (typep result 'mq-backend-amqp:amqp-transport-error)
       (mq-backend-amqp:amqp-transport-error-cause result)))

(deftest amqps-good-chain-and-ip-host
  (ok (eq :connected (%amqps-connect "server" #'%handshake-script
                                     :tls-ca-file (%test-cert "server.crt")))
      "CA file, 127.0.0.1 in the certificate's IP entries"))

(deftest amqps-host-is-checked
  (let* ((e (%amqps-connect "other-host" #'%handshake-script
                            :tls-ca-file (%test-cert "other-host.crt")))
         (cause (%transport-cause e)))
    (ok (typep cause 'cl-stack-ssl:ssl-verify-error) "a trusted chain for another name")
    (ok (equal "127.0.0.1" (and cause (cl-stack-ssl:tls-error-hostname cause))))
    (ng (search "S3cr3t" (princ-to-string e)) "no password in the error")))

(deftest amqps-untrusted-chain-by-default
  (ok (typep (%transport-cause (%amqps-connect "server" #'%handshake-script))
             'cl-stack-ssl:ssl-verify-error)
      "OS trust store, :tls-verify :required by default"))

(deftest amqps-verify-off-when-asked
  (ok (eq :connected (%amqps-connect "server" #'%handshake-script :tls-verify nil))))

(deftest amqps-non-tls-peer
  (let ((cause (%transport-cause
                (%amqps-connect nil (lambda (s)
                                      (write-sequence (map '(vector (unsigned-byte 8)) #'char-code
                                                           "AMQP not TLS")
                                                      s)
                                      (force-output s))
                                :tls-ca-file (%test-cert "server.crt")))))
    (ok (typep cause 'cl-stack-ssl:tls-handshake-error))
    (ok (typep (and cause (cl-stack-ssl:tls-error-cause cause)) 'cl-stack-ssl:cl+ssl-error)
        "cl+ssl's condition is kept")))
