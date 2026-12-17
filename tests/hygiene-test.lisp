(in-package #:mq-backend-amqp/tests)

;;; Public interface only: no PKG::NAME of another system in this repo.

(defparameter *own-packages* '("mq-backend-amqp" "mq-backend-amqp/tests"))

(defun %pkg-char-p (c)
  (or (alphanumericp c) (find c "+-./_*%")))

(defun %code-text (file)
  "FILE's text with strings, comments and character literals blanked out."
  (let* ((text (uiop:read-file-string file :external-format :utf-8))
         (out (copy-seq text))
         (n (length text))
         (i 0))
    (flet ((blank (from to) (fill out #\Space :start from :end (min to n))))
      (loop while (< i n)
            do (let ((c (char text i)))
                 (cond ((char= c #\")
                        (let ((j (1+ i)))
                          (loop while (and (< j n) (char/= (char text j) #\"))
                                do (incf j (if (char= (char text j) #\\) 2 1)))
                          (blank i (1+ j))
                          (setf i (1+ j))))
                       ((char= c #\;)
                        (let ((j (or (position #\Newline text :start i) n)))
                          (blank i j)
                          (setf i j)))
                       ((and (char= c #\#) (< (1+ i) n) (char= (char text (1+ i)) #\|))
                        (let ((j (or (search "|#" text :start2 i) n)))
                          (blank i (+ j 2))
                          (setf i (+ j 2))))
                       ((and (char= c #\#) (< (1+ i) n) (char= (char text (1+ i)) #\\))
                        (blank i (+ i 3))
                        (setf i (+ i 3)))
                       (t (incf i))))))
    out))

(defun %internal-refs (file)
  "Package prefixes of the PKG::NAME references in FILE's code."
  (loop with code = (%code-text file)
        for start = 0 then (+ pos 2)
        for pos = (search "::" code :start2 start)
        while pos
        collect (let ((b (position-if-not #'%pkg-char-p code :end pos :from-end t)))
                  (string-downcase (subseq code (if b (1+ b) 0) pos)))))

(deftest no-internals-of-other-systems
  (let ((root (asdf:system-source-directory "mq-backend-amqp")))
    (dolist (file (append (directory (merge-pathnames "*.asd" root))
                          (directory (merge-pathnames "src/*.lisp" root))
                          (directory (merge-pathnames "tests/*.lisp" root))))
      (let ((foreign (remove-if (lambda (p) (or (string= p "")
                                                (member p *own-packages* :test #'string=)))
                                (%internal-refs file))))
        (ok (null foreign) (format nil "~a: ~{~a~^ ~}" (file-namestring file) foreign))))))
