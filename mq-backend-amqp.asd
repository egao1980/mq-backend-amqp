(defsystem "mq-backend-amqp"
  :version "0.9.1"
  :description "Pure CL AMQP 0-9-1 backend for mq-protocol: framing, handshake (SASL PLAIN), heartbeats, Basic.Get, push delivery to subscribe handlers, TLS through cl-stack-ssl (RabbitMQ target)"
  :author "Nikolai Matiushev"
  :license "MIT"
  ;; binary-protocol 0.1.1 unpacks IEEE infinity / NaN (binary-protocol#5);
  ;; quri 0.7.2 parses userinfo before an IPv6 literal (cl-stack-systems#85);
  ;; io-socket 0.4.0 counts buffered + kernel input (io-protocol#9).
  :depends-on ((:version "mq-protocol" "0.3.0") (:version "binary-protocol" "0.1.1") (:version "redaction-protocol" "0.1.0") "encoding-protocol" "usocket"
               (:version "io-socket" "0.18.2")
               "io-socket/tls"
               (:version "quri" "0.7.2")
               (:version "cl-stack-ssl" "3.5.9.19") "bordeaux-threads")
  :serial t
  :pathname "src"
  :components ((:file "package")
               (:file "codec")
               (:file "methods")
               (:file "frames")
               (:file "connection")
               (:file "session")
               (:file "backend")
               (:file "dispatch"))
  :in-order-to ((test-op (test-op "mq-backend-amqp/tests"))))

(defsystem "mq-backend-amqp/tests"
  :depends-on ("mq-backend-amqp" (:version "rove" "0.15.1") (:version "rove-fixtures" "0.1.2")
               "usocket" "flexi-streams" "bordeaux-threads" "trivial-gray-streams")
  :pathname "tests"
  :serial t
  :components ((:file "package")
               (:file "duplex")
               (:file "frame-test")
               (:file "connection-test")
               (:file "connect-test")
               (:file "session-test")
               (:file "cancel-test")
               (:file "notification-test")
               (:file "evidence-r2-test")
               (:file "round3-test")
               (:file "evidence-r3-test")
               (:file "delivery-test")
               (:file "heartbeat-test")
               (:file "codec-url-test")
               (:file "adversarial-r4-test")
               (:file "hardening-test")
               (:file "adversarial-r5-test")
               (:file "adversarial-r6-test")
               (:file "release-022-test")
               (:file "leftovers-014-test")
               (:file "dispatch-test")
               (:file "review-1217-test")
               (:file "tls-client-test")
               (:file "hygiene-test")
               (:module "certs" :components ((:static-file "server.crt") (:static-file "server.key")
                                             (:static-file "other-host.crt") (:static-file "other-host.key"))))
  :perform (test-op (o c)
                    (unless (symbol-call :rove :run c)
                      (error "tests failed for ~A" (component-name c)))))
