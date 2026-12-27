(in-package #:mq-backend-amqp/tests)

;;; IN and OUT as one stream.  Not MAKE-TWO-WAY-STREAM: over Gray streams its
;;; octet reads and writes fail on ABCL 1.9.3 (#30).

(defclass %duplex (trivial-gray-streams:fundamental-binary-input-stream
                   trivial-gray-streams:fundamental-binary-output-stream
                   trivial-gray-streams:trivial-gray-stream-mixin)
  ((in :initarg :in :reader %duplex-in)
   (out :initarg :out :reader %duplex-out)))

(defun %duplex (in out)
  (make-instance '%duplex :in in :out out))

(defmethod stream-element-type ((s %duplex))
  '(unsigned-byte 8))

(defmethod trivial-gray-streams:stream-read-byte ((s %duplex))
  (read-byte (%duplex-in s) nil :eof))

(defmethod trivial-gray-streams:stream-read-sequence ((s %duplex) seq start end &key)
  (read-sequence seq (%duplex-in s) :start start :end end))

(defmethod trivial-gray-streams:stream-listen ((s %duplex))
  (listen (%duplex-in s)))

(defmethod trivial-gray-streams:stream-write-byte ((s %duplex) byte)
  (write-byte byte (%duplex-out s)))

(defmethod trivial-gray-streams:stream-write-sequence ((s %duplex) seq start end &key)
  (write-sequence seq (%duplex-out s) :start start :end end))

(defmethod trivial-gray-streams:stream-force-output ((s %duplex))
  (force-output (%duplex-out s)))

(defmethod trivial-gray-streams:stream-finish-output ((s %duplex))
  (finish-output (%duplex-out s)))
