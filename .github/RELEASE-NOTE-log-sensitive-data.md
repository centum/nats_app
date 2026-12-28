<!-- release.yml does not publish this file: paste it into the GitHub release draft, then delete it. -->
# Announcements
* Message payloads are now logged at DEBUG only. If you relied on seeing them in INFO, WARNING or ERROR logs, enable DEBUG for the `nats_app.*` loggers:

  ```python
  logging.getLogger("nats_app").setLevel(logging.DEBUG)
  ```

  Your log handlers must also let DEBUG records through. DEBUG output contains full payloads, so be careful with it in production.

## What changed in the logs
* Task and `log_request` messages above DEBUG no longer include task arguments, message data or results. They keep the subject, task name, retry count, delay, duration and message size where available.
* Connect and reconnect messages show only the server host and port, without the user, password or token from the URL.
* Validation errors are logged with their error types only. NATS client errors are logged with their class name; the full text is at DEBUG.
* Tracebacks of other exceptions still include the exception text, which can contain payload data.

## Other changes
* A message that names a task not registered for its subject no longer stops the rest of its batch. It is still redelivered, now after `fail_delay` instead of `ack_wait`.
* A bad message no longer stops the rest of its batch when `clean_bad_messages=True`.
