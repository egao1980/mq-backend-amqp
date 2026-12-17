(defsystem "mq-backend-amqp"
  :version "0.6.0"
  :description "Pure CL AMQP 0-9-1 backend for mq-protocol: framing, handshake (SASL PLAIN), heartbeats, Basic.Get, push delivery to subscribe handlers, TLS through cl-stack-ssl (RabbitMQ target)"
  :author "Nikolai Matiushev"
  :license "MIT"
  ;; binary-protocol 0.1.1 unpacks IEEE infinity / NaN (binary-protocol#5);
  ;; quri 0.7.2 parses userinfo before an IPv6 literal (cl-stack-systems#85);
  ;; io-socket 0.4.0 counts buffered + kernel input (io-protocol#9).
  :depends-on ("mq-protocol" (:version "binary-protocol" "0.1.1") "encoding-protocol" "usocket"
               (:version "io-socket" "0.4.0")
               (:version "quri" "0.7.2")
               "cl-stack-ssl" "bordeaux-threads")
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
  :depends-on ("mq-backend-amqp" "rove" "usocket" "flexi-streams" "bordeaux-threads" "trivial-gray-streams")
  :pathname "tests"
  :serial t
  :components ((:file "package")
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
               (:file "review-1217-test"))
  :perform (test-op (o c)
                    (unless (symbol-call :rove :run c)
                      (error "tests failed for ~A" (component-name c)))))
