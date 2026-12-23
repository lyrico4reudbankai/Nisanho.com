"""Gunicorn configuration for the Nisanho web app.

The application runs its own background email worker and supervisor threads.
Gunicorn's worker_exit hook stops them when a worker exits so a graceful
restart/shutdown does not leave them running or allow a restart after the
worker is going down.

The app module is already imported in the worker; look it up in sys.modules
instead of importing it here, which would run the module-level email startup
again before the worker is exiting.
"""


def worker_exit(server, worker):
    """Stop the email worker/supervisor and block restarts during shutdown."""
    import sys

    app_module = sys.modules.get("app")
    if app_module is None:
        return
    try:
        app_module._begin_email_shutdown()
    except Exception:
        # Shutdown must never fail the worker exit; logging may be gone.
        pass